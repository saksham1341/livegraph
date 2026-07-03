from __future__ import annotations
import asyncio
import json


def _jsonable(v):
    try:
        json.dumps(v)
        return v
    except Exception:
        return str(v)

def to_wire(e):
    t = type(e).__name__
    if t == "GraphCreated":
        return {"kind": t, "graph_id": e.graph_id, "owner": e.owner}
    if t == "AddNode":
        label = (e.inputs.get("label") or e.inputs.get("query") or e.inputs.get("question")
                 if isinstance(e.inputs, dict) else None)
        return {"kind": t, "node_id": e.node_id, "graph_id": e.graph_id,
                "node_type": e.node_type, "parent": e.parent,
                "deps": list(e.deps), "label": label,
                "inputs": _jsonable(e.inputs)}
    if t == "UpdateNode":
        st = e.fields.get("status") if isinstance(e.fields, dict) else None
        if st is None:
            return None
        return {"kind": t, "node_id": e.node_id,
                "status": getattr(st, "value", st)}
    if t == "NodeComplete":
        return {"kind": t, "node_id": e.node_id, "status": "COMPLETE",
                "result": _jsonable(e.result)}
    if t == "NodeFailed":
        return {"kind": t, "node_id": e.node_id, "status": "FAILED", "error": e.error}
    if t == "NodeCancelled":
        return {"kind": t, "node_id": e.node_id, "status": "CANCELLED"}
    if t == "GraphComplete":
        return {"kind": t, "graph_id": e.graph_id}
    if t == "NeedPlanner":
        return {"kind": t, "reason": e.reason}
    return None

class DashboardHub:
    def __init__(self):
        self._buffer: list = []
        self._subs: list[asyncio.Queue] = []

    def publish(self, event) -> None:
        wire = to_wire(event)
        if wire is None:
            return
        self._buffer.append(wire)
        for q in self._subs:
            q.put_nowait(wire)

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue()
        for wire in self._buffer:
            q.put_nowait(wire)
        self._subs.append(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        if q in self._subs:
            self._subs.remove(q)

    def reset(self) -> None:
        """Clear the replay buffer and tell live subscribers to reset the view -- so a
        new goal invocation starts from a blank graph."""
        self._buffer.clear()
        evt = {"kind": "Reset"}
        self._buffer.append(evt)
        for q in self._subs:
            q.put_nowait(evt)
