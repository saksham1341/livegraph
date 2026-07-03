import asyncio
from workspace_runtime.events import Status, GraphCreated, AddNode, NodeFailed
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem
import workspace_runtime.planner_node  # registers "Planner"

async def _fail(ctx):
    raise RuntimeError("boom")
register_node("FailTool", _fail)

async def test_repair_planner_reuses_surviving_upstream():
    ws = Workspace(); loop = EventLoop(ws); loop.goal = "g"
    seen_view = {}
    async def repair_stub(goal, view):
        if view.get("reason") != "REPAIR":
            return PlanBatch(nodes=[])
        seen_view.update(view)
        survivor_id = next(iter(view["survivors"]))          # the completed upstream
        return PlanBatch(nodes=[
            WorkItem(id="redo", node_type="Tool", inputs={"v": 99}, deps=[survivor_id]),
        ])
    planning.set_planner(repair_stub)
    # ScriptedPlanner P owns g1 and scripts: upstream 'a' (Tool, completes) ->
    # 'b' (FailTool, fails); 'c' depends on 'b'. ScriptedPlanner is a built-in
    # planner impl, so its ctx.emit is wired and its emits are tagged with "P".
    loop.submit(GraphCreated("g1", "P"))
    loop.submit(AddNode("P", None, "ScriptedPlanner", {"script": [
        AddNode("a", "P", "Tool", {"v": 1}, [], "g1", "P"),
        AddNode("b", "P", "FailTool", {}, ["a"], "g1", "P"),
        AddNode("c", "P", "Tool", {}, ["b"], "g1", "P"),
    ]}, [], "g1", "P"))
    await loop.run_until_idle()
    assert "survivors" in seen_view
    assert "a" in seen_view["survivors"]
    assert seen_view["survivors"]["a"] == {"v": 1}
    redo = [n for n in ws.nodes.values()
            if n.node_type == "Tool" and n.result == {"v": 99}]
    assert len(redo) == 1
    assert "a" in redo[0].deps            # reused the surviving upstream
    assert ws.nodes["a"].status == Status.COMPLETE   # survivor untouched
