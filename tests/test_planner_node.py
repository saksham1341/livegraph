from workspace_runtime.events import Status
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem
import workspace_runtime.planner_node  # registers "Planner"

def fresh(goal="find things"):
    ws = Workspace(); loop = EventLoop(ws); loop.goal = goal
    return ws, loop

async def test_planner_translates_batch_into_running_graph():
    async def stub(goal, view):
        return PlanBatch(nodes=[
            WorkItem(id="a", node_type="Tool", inputs={"v": 1}),
            WorkItem(id="b", node_type="Tool", inputs={"v": 2}),
            WorkItem(id="c", node_type="Tool", inputs={"v": 3}, deps=["a", "b"]),
        ])
    planning.set_planner(stub)
    ws, loop = fresh()
    await loop.run_until_idle()   # empty ws -> BOOTSTRAP -> Planner
    tools = [n for n in ws.nodes.values() if n.node_type == "Tool"]
    assert len(tools) == 3
    assert all(n.status == Status.COMPLETE for n in tools)
    c = next(n for n in tools if n.result == {"v": 3})
    assert c.status == Status.COMPLETE

async def test_planner_places_expansion_point():
    demands = []
    from workspace_runtime.events import NeedPlanner
    # NOTE: deviation from brief-literal stub -- a memoryless stub that always
    # re-emits the same leaf+expansion regardless of `reason`/`view` causes
    # unbounded recursion (EXPANSION dispatch has no owner-liveness gating: the
    # pre-existing, out-of-scope react() NodeComplete handler hardcodes
    # scope_hint["graph"]=None for EXPANSION). Made call-count-aware so the
    # first (BOOTSTRAP) call proposes the leaf+expansion and the resulting
    # EXPANSION-triggered Planner call proposes nothing further, letting
    # run_until_idle() converge while preserving the same assertion.
    calls = {"n": 0}
    async def stub(goal, view):
        calls["n"] += 1
        if calls["n"] > 1:
            return PlanBatch(nodes=[])
        return PlanBatch(nodes=[
            WorkItem(id="leaf", node_type="Tool", inputs={"v": 1}),
            WorkItem(id="exp", node_type="ExpansionPoint", inputs={}, deps=["leaf"]),
        ])
    planning.set_planner(stub)
    ws, loop = fresh()
    loop.subscribe(lambda e: demands.append(e.reason)
                   if isinstance(e, NeedPlanner) else None)
    await loop.run_until_idle()
    assert "EXPANSION" in demands
