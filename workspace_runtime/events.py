from __future__ import annotations
from dataclasses import dataclass, field, asdict
from enum import Enum

class Status(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETE = "COMPLETE"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"

# --- intent events (planners only) ---
@dataclass(frozen=True)
class AddNode:
    node_id: str
    parent: str | None
    node_type: str
    inputs: dict
    deps: list[str]
    graph_id: str
    emitter: str | None = None

@dataclass(frozen=True)
class UpdateNode:
    node_id: str
    fields: dict
    emitter: str | None = None

@dataclass(frozen=True)
class DeleteNode:
    node_id: str
    emitter: str | None = None

@dataclass(frozen=True)
class AddEdge:
    frm: str
    to: str
    emitter: str | None = None

@dataclass(frozen=True)
class DeleteEdge:
    frm: str
    to: str
    emitter: str | None = None

# --- fact events (runtime only) ---
@dataclass(frozen=True)
class GraphCreated:
    graph_id: str
    owner: str

@dataclass(frozen=True)
class NodeComplete:
    node_id: str
    result: object = None

@dataclass(frozen=True)
class NodeFailed:
    node_id: str
    error: str = ""

@dataclass(frozen=True)
class NodeCancelled:
    node_id: str

@dataclass(frozen=True)
class GraphComplete:
    graph_id: str

@dataclass(frozen=True)
class NeedPlanner:
    reason: str            # BOOTSTRAP | REPAIR | EXPANSION
    scope_hint: object = None

Event = (AddNode | UpdateNode | DeleteNode | AddEdge | DeleteEdge |
         GraphCreated | NodeComplete | NodeFailed | NodeCancelled |
         GraphComplete | NeedPlanner)

_REGISTRY = {cls.__name__: cls for cls in (
    AddNode, UpdateNode, DeleteNode, AddEdge, DeleteEdge,
    GraphCreated, NodeComplete, NodeFailed, NodeCancelled,
    GraphComplete, NeedPlanner)}

def event_to_dict(e) -> dict:
    d = asdict(e)
    d["kind"] = type(e).__name__
    return d

def event_from_dict(d: dict):
    d = dict(d)
    cls = _REGISTRY[d.pop("kind")]
    return cls(**d)
