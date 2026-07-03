from workspace_runtime.events import (
    Status, GraphCreated, AddNode, NodeComplete, NeedPlanner,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop

async def test_bootstrap_dispatches_seed_planner():
    ws = Workspace()
    loop = EventLoop(ws)
    def script_for(planner_id, gid):
        # seed planner's script: emit one Tool node into the planner's own graph
        return [AddNode("c1", planner_id, "Tool", {"v": 9}, [], gid, planner_id)]
    loop.bootstrap_script = script_for
    await loop.run_until_idle()
    assert "c1" in ws.nodes
    assert ws.nodes["c1"].status == Status.COMPLETE
    assert ws.nodes["c1"].result == {"v": 9}

async def test_write_locality_guard_rejects_foreign_write():
    ws = Workspace()
    loop = EventLoop(ws)
    loop.submit(GraphCreated("g1", "p1"))                      # g1 owned by p1
    loop.submit(AddNode("x", None, "Tool", {}, [], "g1", "p2"))  # emitter p2 writes into g1
    await loop.run_until_idle()
    assert any(getattr(e, "node_id", None) == "x" for e in loop.rejected)
    assert "x" not in ws.nodes

async def test_one_owner_per_region_queues_until_dormant():
    ws = Workspace()
    loop = EventLoop(ws)
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("p1", None, "ScriptedPlanner", {}, [], "g1", "p1"))  # empty script -> completes, then dormant
    loop.submit(NeedPlanner("EXPANSION", {"graph": "g1"}))                   # queued while p1 live
    await loop.run_until_idle()
    assert loop.pending_demands == []   # drained after p1 goes dormant
