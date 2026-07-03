from workspace_runtime.events import (
    Status, GraphCreated, AddNode, NodeComplete, NodeFailed, NodeCancelled,
)
from workspace_runtime.workspace import Workspace

def seed_graph(ws, gid="g1", owner="p1"):
    ws.apply(GraphCreated(graph_id=gid, owner=owner))

def test_add_root_node_registers_in_graph():
    ws = Workspace()
    seed_graph(ws)
    ws.apply(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    assert ws.nodes["n1"].graph_id == "g1"
    assert "n1" in ws.graphs["g1"]
    assert ws.nodes["n1"].status == Status.PENDING
    assert ws.owns("p1", "g1")
    assert ws.graph_of("n1") == "g1"

def test_child_inherits_graph():
    ws = Workspace()
    seed_graph(ws)
    ws.apply(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    ws.apply(AddNode("n2", "n1", "Tool", {}, [], "g1", "p1"))
    assert ws.nodes["n2"].graph_id == "g1"

def test_deps_build_remaining_and_revdeps():
    ws = Workspace()
    seed_graph(ws)
    ws.apply(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    ws.apply(AddNode("n2", None, "Tool", {}, ["n1"], "g1", "p1"))
    assert ws.remaining_deps["n2"] == 1
    assert ws.rev_deps["n1"] == {"n2"}

def test_node_complete_marks_status_and_decrements():
    ws = Workspace()
    seed_graph(ws)
    ws.apply(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    ws.apply(AddNode("n2", None, "Tool", {}, ["n1"], "g1", "p1"))
    ws.apply(NodeComplete("n1", {"r": 1}))
    assert ws.nodes["n1"].status == Status.COMPLETE
    assert ws.nodes["n1"].result == {"r": 1}
    assert ws.remaining_deps["n2"] == 0

def test_cancel_and_fail_are_terminal():
    ws = Workspace()
    seed_graph(ws)
    ws.apply(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    ws.apply(NodeFailed("n1", "boom"))
    assert ws.is_terminal("n1")
    ws.apply(AddNode("n2", None, "Tool", {}, [], "g1", "p1"))
    ws.apply(NodeCancelled("n2"))
    assert ws.nodes["n2"].status == Status.CANCELLED

def test_log_is_appended_in_order():
    ws = Workspace()
    seed_graph(ws)
    ws.apply(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    assert [type(e).__name__ for e in ws.log] == ["GraphCreated", "AddNode"]
