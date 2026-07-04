from __future__ import annotations
import asyncio
from workspace_runtime.events import (
    Status, UpdateNode, NodeComplete, NodeFailed, NodeCancelled,
    AddNode, GraphCreated, NeedPlanner,
    GraphComplete,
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
        self._pending_graph = {}
        self.rejected: list = []
        self.pending_demands: list = []
        self.pending_repairs: list = []
        self.bootstrap_script = None
        self.goal = ""
        self.max_events = 10_000
        self.max_planner_rounds = 16
        self._planner_rounds = 0
        self._applied = 0
        self._graph_completed = set()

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
        emitter = getattr(event, "emitter", None)
        if emitter is None:
            return True                       # runtime facts / status updates: exempt
        # Planner intent is AddNode-only. Removal and mutation are the runtime's
        # deterministic job (cone-cancellation facts), so a planner never emits
        # anything but AddNode -- reject any other emitter-tagged event.
        if not isinstance(event, AddNode):
            return False
        o = self.ws.owners.get(event.graph_id)    # write-locality: own graphs only
        return not (o is not None and o[0] != emitter)

    def _planner_add_node(self, pid, node_type, inputs, deps=None, parent=None) -> str:
        deps = list(deps or [])
        nid = self.alloc_node()
        if parent is None:
            gid = self.alloc_graph()
            self.submit(GraphCreated(gid, pid))
        else:
            gid = self._graph_of_pending(parent)
        self._pending_graph[nid] = gid
        self.submit(AddNode(nid, parent, node_type, inputs, deps, gid, pid))
        return nid

    def _graph_of_pending(self, node_id) -> str:
        if node_id in self.ws.nodes:
            return self.ws.graph_of(node_id)
        return self._pending_graph[node_id]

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
                self._maybe_graph_complete(self.ws.graph_of(event.node_id))
                self._drain_pending()
            case NodeFailed():
                self._maybe_graph_complete(self.ws.graph_of(event.node_id))
                self._handle_failure(event.node_id)
                self._drain_pending()
            case NodeCancelled():
                for consumer in self.ws.rev_deps.get(event.node_id, set()):
                    self._maybe_dispatch(consumer)   # surface born-dead consumers -> cancel
                self._maybe_graph_complete(self.ws.graph_of(event.node_id))
            case NeedPlanner():
                self._handle_need_planner(event)

    def _maybe_graph_complete(self, graph_id) -> None:
        if graph_id in self._graph_completed:
            return
        members = self.ws.graphs.get(graph_id, set())
        if not members:
            return
        terminal = {Status.COMPLETE, Status.FAILED, Status.CANCELLED}
        if all(self.ws.nodes[n].status in terminal for n in members):
            self._graph_completed.add(graph_id)
            self.submit(GraphComplete(graph_id))

    def _handle_failure(self, node_id: str) -> None:
        cone = self.ws.compute_cone(node_id)
        merged = set(cone)
        rest = []
        for c in self.pending_repairs:
            if c & merged:
                merged |= c
            else:
                rest.append(c)
        self.pending_repairs = rest
        owner_graph = self.ws.graph_of(node_id)
        o = self.ws.owners.get(owner_graph)
        if o is not None and o[1]:
            self.pending_repairs.append(merged)
            return
        self._execute_repair(merged)

    def _execute_repair(self, cone: set) -> None:
        for nid in cone:
            rec = self.ws.nodes.get(nid)
            if rec and rec.status not in (Status.COMPLETE,
                                          Status.CANCELLED, Status.FAILED):
                self.submit(NodeCancelled(nid))
        self.submit(NeedPlanner("REPAIR", {"cone": list(cone), "graph": None}))

    def _handle_need_planner(self, event) -> None:
        scope = event.scope_hint or {}
        gid = scope.get("graph") if isinstance(scope, dict) else None
        if gid is not None:
            o = self.ws.owners.get(gid)
            if o is not None and o[1]:
                self.pending_demands.append(event)
                return
        self.dispatch_planner(event)

    def dispatch_planner(self, event) -> None:
        self._planner_rounds += 1
        if self._planner_rounds > self.max_planner_rounds:
            return  # runaway backstop: stop authoring new work; graph finishes as-is
        pid = self.alloc_node()
        gid = self.alloc_graph()
        self.submit(GraphCreated(gid, pid))
        # Back-compat: Plan-1 tests set `bootstrap_script` and expect the old
        # ScriptedPlanner path. Honor it when present; otherwise dispatch the real
        # Planner node (bootstrap, repair, and expansion).
        if event.reason == "BOOTSTRAP" and self.bootstrap_script is not None:
            script = self.bootstrap_script(pid, gid)
            inputs = {"script": script, "reason": event.reason, "scope": event.scope_hint}
            self.submit(AddNode(pid, None, "ScriptedPlanner", inputs, [], gid, pid))
            return
        import workspace_runtime.planner_node  # noqa: F401 — registers the "Planner" node impl
        inputs = {"goal": self.goal, "reason": event.reason,
                  "scope": event.scope_hint, "view": self._planner_view(event)}
        self.submit(AddNode(pid, None, "Planner", inputs, [], gid, pid))

    def _planner_view(self, event) -> dict:
        if event.reason == "EXPANSION":
            # Resolve the watched leaf ids to their results so the expansion planner
            # can plan the next layer from what was FOUND, not just which ids finished
            # (symmetric with how REPAIR resolves survivor ids to results below).
            scope = event.scope_hint or {}
            watched = {}
            for nid in scope.get("watched", []):
                rec = self.ws.nodes.get(nid)
                if rec is not None and rec.status == Status.COMPLETE:
                    watched[nid] = rec.result
            return {"reason": "EXPANSION", "watched": watched}
        if event.reason != "REPAIR":
            return {"reason": event.reason, "scope": event.scope_hint}
        scope = event.scope_hint or {}
        cone = set(scope.get("cone", []))
        failed, cancelled = [], []
        survivor_ids = set()
        for nid in cone:
            rec = self.ws.nodes.get(nid)
            if rec is None:
                continue
            entry = {"id": nid, "node_type": rec.node_type,
                     "inputs": rec.inputs, "deps": list(rec.deps)}
            if rec.status == Status.FAILED:
                entry["error"] = rec.error        # WHY it broke — the repair signal
                failed.append(entry)              # the actual culprit(s)
            else:
                cancelled.append(entry)           # collateral downstream to rebuild
            for d in rec.deps:
                if d not in cone:
                    survivor_ids.add(d)          # depended-on, outside the cone
        survivors = {}
        pending = {}
        for d in survivor_ids:
            rec = self.ws.nodes.get(d)
            if rec is None:
                continue
            if rec.status == Status.COMPLETE:
                survivors[d] = rec.result                     # done — reuse the result
            elif rec.status in (Status.RUNNING, Status.PENDING):
                pending[d] = {"node_type": rec.node_type,     # in-flight — optimistic wire
                              "inputs": rec.inputs, "status": rec.status.name}
        return {"reason": "REPAIR", "failed": failed, "cancelled": cancelled,
                "survivors": survivors, "pending": pending}

    def _drain_pending(self) -> None:
        still = []
        for dem in self.pending_demands:
            scope = dem.scope_hint or {}
            gid = scope.get("graph") if isinstance(scope, dict) else None
            o = self.ws.owners.get(gid) if gid else None
            if o is not None and o[1]:
                still.append(dem)
            else:
                self.dispatch_planner(dem)
        self.pending_demands = still
        ready, waiting = [], []
        for cone in self.pending_repairs:
            live = any(self.ws.owners.get(self.ws.graph_of(n), [None, False])[1]
                       for n in cone if n in self.ws.nodes)
            (waiting if live else ready).append(cone)
        self.pending_repairs = waiting
        for cone in ready:
            self._execute_repair(cone)

    def _maybe_dispatch(self, node_id: str) -> None:
        rec = self.ws.nodes.get(node_id)
        if rec is None or rec.status != Status.PENDING:
            return
        # Born-dead: a dep that reached a terminal state without a result can never
        # satisfy us (e.g. an optimistically-wired PENDING input that failed/was cancelled
        # before this node landed). Drop it — don't heal it. Whatever failed/cancelled that
        # dep already owns a repair rebuilding that region toward the goal, which will
        # reconstruct this node's deliverable in its fresh graph.
        for d in rec.deps:
            dr = self.ws.nodes.get(d)
            if dr is not None and dr.status in (Status.FAILED, Status.CANCELLED):
                self.submit(NodeCancelled(node_id))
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
        add_node = None
        node_exists = None
        if rec.node_type_is_planner():
            pid = rec.node_id
            def emit(item, _pid=pid):
                self.submit(self._tag_emitter(item, _pid))
            def add_node(node_type, inputs, deps=None, parent=None, _pid=pid):
                return self._planner_add_node(_pid, node_type, inputs, deps, parent)
            def node_exists(nid, _ws=self.ws):
                return nid in _ws.nodes
        return NodeContext(rec.node_id, rec.inputs, dep_results, emit,
                           add_node=add_node, node_exists=node_exists)

    def _tag_emitter(self, item, pid):
        from dataclasses import replace
        if hasattr(item, "emitter"):
            return replace(item, emitter=pid)
        return item

    async def _execute(self, rec) -> None:
        impl = NODE_IMPLS.get(rec.node_type)
        if impl is None:
            self.running.discard(rec.node_id)
            self.submit(NodeFailed(rec.node_id, f"no impl for node_type {rec.node_type!r}"))
            return
        ctx = self._make_ctx(rec)
        status, payload = await run_node(impl, ctx)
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
            self._applied += 1
            if self._applied > self.max_events:
                raise RuntimeError("event budget exceeded")
            for fn in self.subscribers:
                try:
                    fn(event)
                except Exception:
                    pass  # observers (dashboard/narrator) must never crash the runtime
            self.react(event)
