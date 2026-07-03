from __future__ import annotations
from dataclasses import dataclass
from workspace_runtime.events import (
    Status, AddNode, UpdateNode, DeleteNode, AddEdge, DeleteEdge,
    GraphCreated, NodeComplete, NodeFailed, NodeCancelled, GraphComplete,
)

_TERMINAL = {Status.COMPLETE, Status.FAILED, Status.CANCELLED}

@dataclass
class NodeRecord:
    node_id: str
    graph_id: str
    node_type: str
    inputs: dict
    deps: list[str]
    status: Status = Status.PENDING
    result: object = None
    error: str = ""
    owner_id: str | None = None

    def node_type_is_planner(self) -> bool:
        return self.node_type in ("ScriptedPlanner", "SlowPlanner", "Planner",
                                  "HeldPlanner", "RootingPlanner")

class Workspace:
    def __init__(self):
        self.nodes: dict[str, NodeRecord] = {}
        self.graphs: dict[str, set[str]] = {}
        self.owners: dict[str, list] = {}          # gid -> [planner_id, live]
        self.rev_deps: dict[str, set[str]] = {}    # node -> consumers
        self.remaining_deps: dict[str, int] = {}
        self.log: list = []

    def graph_of(self, node_id: str) -> str:
        return self.nodes[node_id].graph_id

    def owns(self, planner_id: str, graph_id: str) -> bool:
        o = self.owners.get(graph_id)
        return o is not None and o[0] == planner_id

    def is_terminal(self, node_id: str) -> bool:
        return self.nodes[node_id].status in _TERMINAL

    def apply(self, e) -> None:
        self.log.append(e)
        match e:
            case GraphCreated():
                self.graphs.setdefault(e.graph_id, set())
                self.owners[e.graph_id] = [e.owner, True]
            case AddNode():
                rec = NodeRecord(e.node_id, e.graph_id, e.node_type,
                                 e.inputs, list(e.deps), owner_id=e.emitter)
                self.nodes[e.node_id] = rec
                self.graphs.setdefault(e.graph_id, set()).add(e.node_id)
                self.remaining_deps[e.node_id] = sum(
                    1 for d in e.deps if self.nodes.get(d) is None
                    or self.nodes[d].status != Status.COMPLETE)
                self.rev_deps.setdefault(e.node_id, set())
                for d in e.deps:
                    self.rev_deps.setdefault(d, set()).add(e.node_id)
            case UpdateNode():
                rec = self.nodes[e.node_id]
                for k, v in e.fields.items():
                    setattr(rec, k, v)
            case DeleteNode():
                rec = self.nodes.pop(e.node_id, None)
                if rec:
                    self.graphs.get(rec.graph_id, set()).discard(e.node_id)
            case AddEdge():
                self.rev_deps.setdefault(e.frm, set()).add(e.to)
                self.nodes[e.to].deps.append(e.frm)
                if self.nodes[e.frm].status != Status.COMPLETE:
                    self.remaining_deps[e.to] = self.remaining_deps.get(e.to, 0) + 1
            case DeleteEdge():
                self.rev_deps.get(e.frm, set()).discard(e.to)
            case NodeComplete():
                rec = self.nodes[e.node_id]
                rec.status = Status.COMPLETE
                rec.result = e.result
                self._release_dependents(e.node_id)
                self._maybe_planner_dormant(rec)
            case NodeFailed():
                rec = self.nodes[e.node_id]
                rec.status = Status.FAILED
                rec.error = e.error
                self._maybe_planner_dormant(rec)
            case NodeCancelled():
                self.nodes[e.node_id].status = Status.CANCELLED
            case GraphComplete():
                pass  # observability only

    def _release_dependents(self, node_id: str) -> None:
        for consumer in self.rev_deps.get(node_id, set()):
            if consumer in self.remaining_deps and self.remaining_deps[consumer] > 0:
                self.remaining_deps[consumer] -= 1

    def _maybe_planner_dormant(self, rec: NodeRecord) -> None:
        if rec.node_type == "Planner" or rec.node_type_is_planner():
            for gid, o in self.owners.items():
                if o[0] == rec.node_id:
                    o[1] = False  # dormant

    def compute_cone(self, node_id: str) -> set[str]:
        cone = {node_id}
        frontier = list(self.rev_deps.get(node_id, set()))
        while frontier:
            n = frontier.pop()
            if n in cone:
                continue
            cone.add(n)
            frontier.extend(self.rev_deps.get(n, set()))
        return cone
