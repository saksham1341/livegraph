from __future__ import annotations
import asyncio
from workspace_runtime.events import (
    Status, UpdateNode, NodeComplete, NodeFailed, AddNode, GraphCreated, NeedPlanner,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.nodes import NodeContext, NODE_IMPLS, run_node

class EventLoop:
    def __init__(self, workspace: Workspace):
        self.ws = workspace
        self.inbox: asyncio.Queue = asyncio.Queue()
        self.subscribers: list = []
        self.running: set[str] = set()
        self._gid = 0
        self._nid = 0
        self.rejected: list = []
        self.pending_demands: list = []
        self.bootstrap_script = None   # fn(planner_id, graph_id) -> [events]

    def subscribe(self, fn) -> None:
        self.subscribers.append(fn)

    def submit(self, event) -> None:
        self.inbox.put_nowait(event)

    def alloc_graph(self) -> str:
        self._gid += 1
        return f"g{self._gid}"

    def alloc_node(self) -> str:
        self._nid += 1
        return f"n{self._nid}"

    def _admit(self, event) -> bool:
        if isinstance(event, AddNode) and event.emitter is not None:
            o = self.ws.owners.get(event.graph_id)
            if o is not None and o[0] != event.emitter:
                return False   # foreign write into an owned graph
        return True

    def react(self, event) -> None:
        match event:
            case AddNode():
                self._maybe_dispatch(event.node_id)
            case NodeComplete():
                for consumer in self.ws.rev_deps.get(event.node_id, set()):
                    self._maybe_dispatch(consumer)
                rec = self.ws.nodes.get(event.node_id)
                if rec and rec.node_type == "ExpansionPoint":
                    self.submit(NeedPlanner("EXPANSION",
                                {"graph": None, "watched": list(rec.deps)}))
                self._drain_pending()
            case NodeFailed():
                self._drain_pending()
            case NeedPlanner():
                self._handle_need_planner(event)

    def _handle_need_planner(self, event) -> None:
        scope = event.scope_hint or {}
        gid = scope.get("graph") if isinstance(scope, dict) else None
        if gid is not None:
            o = self.ws.owners.get(gid)
            if o is not None and o[1]:      # live owner -> queue
                self.pending_demands.append(event)
                return
        self.dispatch_planner(event)

    def dispatch_planner(self, event) -> None:
        pid = self.alloc_node()
        gid = self.alloc_graph()
        self.submit(GraphCreated(gid, pid))
        script = []
        if event.reason == "BOOTSTRAP" and self.bootstrap_script:
            script = self.bootstrap_script(pid, gid)
        inputs = {"script": script, "reason": event.reason,
                  "scope": event.scope_hint}
        self.submit(AddNode(pid, None, "ScriptedPlanner", inputs, [], gid, pid))

    def _drain_pending(self) -> None:
        still = []
        for dem in self.pending_demands:
            scope = dem.scope_hint or {}
            gid = scope.get("graph") if isinstance(scope, dict) else None
            o = self.ws.owners.get(gid) if gid else None
            if o is not None and o[1]:
                still.append(dem)       # owner still live
            else:
                self.dispatch_planner(dem)
        self.pending_demands = still

    def _maybe_dispatch(self, node_id: str) -> None:
        rec = self.ws.nodes.get(node_id)
        if rec is None or rec.status != Status.PENDING:
            return
        if self.ws.remaining_deps.get(node_id, 0) != 0:
            return
        if node_id in self.running:
            return
        self.running.add(node_id)
        self.submit(UpdateNode(node_id, {"status": Status.RUNNING}))
        asyncio.create_task(self._execute(rec))

    def _make_ctx(self, rec) -> NodeContext:
        dep_results = {d: self.ws.nodes[d].result
                       for d in rec.deps if d in self.ws.nodes}
        emit = None
        if rec.node_type_is_planner():
            pid = rec.node_id
            def emit(item):
                self.submit(self._tag_emitter(item, pid))
        return NodeContext(rec.node_id, rec.inputs, dep_results, emit)

    def _tag_emitter(self, item, pid):
        from dataclasses import replace
        if hasattr(item, "emitter"):
            return replace(item, emitter=pid)
        return item

    async def _execute(self, rec) -> None:
        ctx = self._make_ctx(rec)
        status, payload = await run_node(NODE_IMPLS[rec.node_type], ctx)
        self.running.discard(rec.node_id)
        if status == "complete":
            self.submit(NodeComplete(rec.node_id, payload))
        else:
            self.submit(NodeFailed(rec.node_id, payload))

    async def run_until_idle(self) -> None:
        if not self.ws.nodes and self.inbox.empty():
            self.submit(NeedPlanner("BOOTSTRAP", None))
        while True:
            if self.inbox.empty() and not self.running:
                return
            event = await self.inbox.get()
            if not self._admit(event):
                self.rejected.append(event)
                continue
            self.ws.apply(event)
            for fn in self.subscribers:
                fn(event)
            self.react(event)
