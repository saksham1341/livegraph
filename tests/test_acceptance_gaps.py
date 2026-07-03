import asyncio
from workspace_runtime.events import Status, GraphCreated, AddNode, NeedPlanner
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node

async def _fail(ctx):
    raise RuntimeError("boom")
register_node("FailTool", _fail)

async def _held_planner(ctx):
    for item in ctx.inputs.get("script", []):
        ctx.emit(item)
    await asyncio.sleep(0.05)
    return None
register_node("HeldPlanner", _held_planner)

async def test_overlapping_cones_coalesce_into_one_repair():
    # Acceptance test 15: two failures whose cones overlap (both feed `shared`)
    # while the owning planner is still live -> queued and merged into ONE repair.
    ws = Workspace()
    loop = EventLoop(ws)
    reps = []
    loop.subscribe(lambda e: reps.append(e)
                   if isinstance(e, NeedPlanner) and e.reason == "REPAIR" else None)
    loop.submit(GraphCreated("g1", "P"))
    loop.submit(AddNode("P", None, "HeldPlanner", {"script": [
        AddNode("f1", "P", "FailTool", {}, [], "g1", "P"),
        AddNode("f2", "P", "FailTool", {}, [], "g1", "P"),
        AddNode("shared", "P", "Tool", {}, ["f1", "f2"], "g1", "P"),
    ]}, [], "g1", "P"))
    await loop.run_until_idle()
    assert len(reps) == 1   # two overlapping cones merged into exactly ONE repair

async def test_two_planners_run_concurrently():
    # Acceptance test 7 (concurrency half): two planners owning disjoint graphs
    # have overlapping RUNNING intervals.
    ws = Workspace()
    loop = EventLoop(ws)
    loop.submit(GraphCreated("g1", "P1"))
    loop.submit(AddNode("P1", None, "HeldPlanner", {"script": []}, [], "g1", "P1"))
    loop.submit(GraphCreated("g2", "P2"))
    loop.submit(AddNode("P2", None, "HeldPlanner", {"script": []}, [], "g2", "P2"))
    task = asyncio.create_task(loop.run_until_idle())
    await asyncio.sleep(0.02)               # both HeldPlanners mid-sleep
    assert ws.nodes["P1"].status == Status.RUNNING
    assert ws.nodes["P2"].status == Status.RUNNING   # disjoint-graph planners overlap
    await task
