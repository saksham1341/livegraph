"""The expansion planner must see the RESULTS of the watched leaves, not just ids,
so it can plan the next layer from what was found (symmetric with REPAIR survivors)."""
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem
import workspace_runtime.planner_node  # registers "Planner"


async def test_expansion_planner_sees_watched_results():
    seen = {}
    async def planner(goal, view):
        if view.get("reason") == "BOOTSTRAP":
            return PlanBatch(nodes=[
                WorkItem(id="leaf", node_type="Tool", inputs={"v": 42}),
                WorkItem(id="exp", node_type="ExpansionPoint", inputs={}, deps=["leaf"]),
            ])
        if view.get("reason") == "EXPANSION":
            seen["view"] = view
        return PlanBatch(nodes=[])
    planning.set_planner(planner)
    ws = Workspace(); loop = EventLoop(ws); loop.goal = "g"
    await loop.run_until_idle()

    assert "view" in seen, "expansion planner should have been invoked"
    watched = seen["view"]["watched"]                 # {real_id: result}
    assert len(watched) == 1
    (real_id, result), = watched.items()
    assert result == {"v": 42}                         # the RESULT, not just the id
