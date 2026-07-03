import asyncio
from workspace_runtime.events import Status
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem
import workspace_runtime.planner_node

async def test_dangling_dep_ref_fails_planner_cleanly_no_stall():
    async def stub(goal, view):
        if view.get("reason") == "REPAIR":
            return PlanBatch(nodes=[])          # let repair settle
        return PlanBatch(nodes=[
            WorkItem(id="a", node_type="Tool", inputs={"v": 1}),
            WorkItem(id="c", node_type="Tool", inputs={"v": 2}, deps=["ghost_9"]),
        ])
    planning.set_planner(stub)
    ws = Workspace(); loop = EventLoop(ws); loop.goal = "g"
    # Must terminate quickly (no infinite stall, no event-budget blowup):
    await asyncio.wait_for(loop.run_until_idle(), timeout=3.0)
    planners = [n for n in ws.nodes.values() if n.node_type == "Planner"]
    assert any(n.status == Status.FAILED for n in planners)   # bad ref -> clean FAILED
    # Validation raises before any emit, so no Tool node was created to stall:
    assert not any(n.node_type == "Tool" and n.status == Status.PENDING
                   for n in ws.nodes.values())
