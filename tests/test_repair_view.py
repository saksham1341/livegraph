"""The repair planner must see WHICH node failed and WHY (its error), distinct from
the collateral cancelled nodes it needs to rebuild."""
from workspace_runtime.events import GraphCreated, AddNode
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch
import workspace_runtime.planner_node  # registers "Planner"


async def _boom(ctx):
    raise RuntimeError("kaboom-42")
register_node("Boom2", _boom)


async def test_repair_view_reports_failed_node_with_error():
    ws = Workspace(); loop = EventLoop(ws); loop.goal = "g"
    seen = {}
    async def repair_stub(goal, view):
        if view.get("reason") == "REPAIR":
            seen.update(view)
        return PlanBatch(nodes=[])
    planning.set_planner(repair_stub)

    # ScriptedPlanner P owns g1: a (completes) -> b (fails) -> c (collateral)
    loop.submit(GraphCreated("g1", "P"))
    loop.submit(AddNode("P", None, "ScriptedPlanner", {"script": [
        AddNode("a", "P", "Tool", {"v": 1}, [], "g1", "P"),
        AddNode("b", "P", "Boom2", {"why": "x"}, ["a"], "g1", "P"),
        AddNode("c", "P", "Tool", {}, ["b"], "g1", "P"),
    ]}, [], "g1", "P"))
    await loop.run_until_idle()

    # the culprit is reported with its error
    assert [f["id"] for f in seen["failed"]] == ["b"]
    assert seen["failed"][0]["node_type"] == "Boom2"
    assert "kaboom-42" in seen["failed"][0]["error"]        # the WHY
    # reusable upstream survives
    assert seen["survivors"].get("a") == {"v": 1}
    # collateral 'c' is in cancelled, and the culprit 'b' is NOT
    assert "c" in [c["id"] for c in seen["cancelled"]]
    assert "b" not in [c["id"] for c in seen["cancelled"]]
