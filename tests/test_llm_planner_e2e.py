from workspace_runtime.events import Status, NeedPlanner
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem
import workspace_runtime.planner_node

async def test_bootstrap_then_expansion_runs_end_to_end():
    calls = {"n": 0}
    async def layered(goal, view):
        calls["n"] += 1
        if calls["n"] == 1:            # bootstrap layer
            return PlanBatch(nodes=[
                WorkItem(id="s", node_type="Tool", inputs={"v": 1}),
                WorkItem(id="exp", node_type="ExpansionPoint", inputs={}, deps=["s"]),
            ])
        # expansion layer: a follow-up node
        return PlanBatch(nodes=[WorkItem(id="syn", node_type="Tool", inputs={"v": 2})])
    planning.set_planner(layered)
    ws = Workspace(); loop = EventLoop(ws); loop.goal = "research X"
    await loop.run_until_idle()
    assert calls["n"] >= 2                                  # at least two planning layers
    tools = [n for n in ws.nodes.values() if n.node_type == "Tool"]
    assert {frozenset(t.result.items()) for t in tools} >= {
        frozenset({("v", 1)}), frozenset({("v", 2)})}
    assert all(n.status in (Status.COMPLETE,) for n in tools)
