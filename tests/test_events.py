import pytest
from workspace_runtime.events import (
    Status, AddNode, NodeComplete, NeedPlanner,
    event_to_dict, event_from_dict,
)

def test_status_values():
    assert Status.PENDING.value == "PENDING"
    assert Status.CANCELLED.value == "CANCELLED"

def test_add_node_fields():
    e = AddNode(node_id="n1", parent=None, node_type="Tool",
                inputs={"x": 1}, deps=["n0"], graph_id="g1", emitter="p1")
    assert e.node_id == "n1"
    assert e.deps == ["n0"]
    assert e.graph_id == "g1"

@pytest.mark.parametrize("event", [
    AddNode("n1", None, "Tool", {"x": 1}, [], "g1", "p1"),
    NodeComplete("n1", {"ok": True}),
    NeedPlanner("REPAIR", {"nodes": ["n1"]}),
])
def test_event_roundtrip(event):
    d = event_to_dict(event)
    assert isinstance(d["kind"], str)
    assert event_from_dict(d) == event
