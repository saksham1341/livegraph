"""A runaway (a planner that always emits a failing node -> repair -> again) must
TERMINATE via the planner-round cap instead of looping forever."""
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem
from workspace_runtime.nodes import register_node
import workspace_runtime.planner_node  # registers "Planner"


async def _boom(ctx):
    raise RuntimeError("boom")
register_node("AlwaysFail", _boom)


async def test_planner_round_cap_terminates_a_repair_loop():
    calls = {"n": 0}
    async def looping(goal, view):
        calls["n"] += 1
        return PlanBatch(nodes=[WorkItem(id="x", node_type="AlwaysFail", inputs={})])
    planning.set_planner(looping)
    ws = Workspace(); loop = EventLoop(ws); loop.max_planner_rounds = 4; loop.goal = "g"
    await loop.run_until_idle()            # must terminate, not hang
    assert calls["n"] == 4                 # bootstrap + repairs, capped at the limit
