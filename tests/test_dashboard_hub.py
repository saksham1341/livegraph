import asyncio
from workspace_runtime.events import GraphCreated, AddNode, UpdateNode, Status, NodeComplete
from workspace_runtime.dashboard.hub import DashboardHub, to_wire

def test_to_wire_shapes():
    assert to_wire(GraphCreated("g1", "p1")) == {"kind": "GraphCreated", "graph_id": "g1", "owner": "p1"}
    an = to_wire(AddNode("n1", None, "Tool", {"label": "searchA"}, ["n0"], "g1", "p1"))
    assert an == {"kind": "AddNode", "node_id": "n1", "graph_id": "g1",
                  "node_type": "Tool", "parent": None, "deps": ["n0"], "label": "searchA",
                  "inputs": {"label": "searchA"}}
    assert to_wire(UpdateNode("n1", {"status": Status.RUNNING})) == {
        "kind": "UpdateNode", "node_id": "n1", "status": "RUNNING"}
    assert to_wire(NodeComplete("n1", {"x": 1})) == {
        "kind": "NodeComplete", "node_id": "n1", "status": "COMPLETE", "result": {"x": 1}}

async def test_late_subscriber_replays_then_tails():
    hub = DashboardHub()
    hub.publish(GraphCreated("g1", "p1"))
    hub.publish(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    q = hub.subscribe()                       # subscribes AFTER two events
    assert q.qsize() == 2                      # replayed both
    first = q.get_nowait(); second = q.get_nowait()
    assert first["kind"] == "GraphCreated" and second["kind"] == "AddNode"
    hub.publish(NodeComplete("n1", None))      # live
    live = q.get_nowait()
    assert live == {"kind": "NodeComplete", "node_id": "n1", "status": "COMPLETE", "result": None}

def test_status_only_updatenode_is_dropped():
    assert to_wire(UpdateNode("n1", {"inputs": {"x": 1}})) is None
