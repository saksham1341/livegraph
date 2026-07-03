import asyncio
from workspace_runtime.events import (
    Status, GraphCreated, AddNode, NodeComplete,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node, NodeContext

async def test_ready_node_dispatches_and_completes():
    ws = Workspace()
    loop = EventLoop(ws)
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("n1", None, "Tool", {"v": 1}, [], "g1", "p1"))
    await loop.run_until_idle()
    assert ws.nodes["n1"].status == Status.COMPLETE
    assert ws.nodes["n1"].result == {"v": 1}

async def test_dependent_dispatches_only_after_dep_completes():
    ws = Workspace()
    loop = EventLoop(ws)
    order = []
    async def rec_tool(ctx): order.append(ctx.node_id); return None
    register_node("Rec", rec_tool)
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("a", None, "Rec", {}, [], "g1", "p1"))
    loop.submit(AddNode("b", None, "Rec", {}, ["a"], "g1", "p1"))
    await loop.run_until_idle()
    assert order == ["a", "b"]

async def test_overlap_node_runs_before_planner_completes():
    # A planner emits one child, then awaits a barrier so it stays RUNNING;
    # the child must dispatch and complete WHILE the planner is still RUNNING.
    ws = Workspace()
    loop = EventLoop(ws)
    barrier = asyncio.Event()
    captured = {}
    async def slow_planner(ctx):
        from workspace_runtime.events import AddNode as AN
        gid = ctx.inputs["child_graph"]
        ctx.emit(AN("c1", None, "Probe", {}, [], gid, None))
        await barrier.wait()           # stay RUNNING
        return None
    async def probe(ctx):
        captured["planner_status"] = ws.nodes["p1"].status
        return None
    register_node("SlowPlanner", slow_planner)
    register_node("Probe", probe)
    loop.submit(GraphCreated("g2", "p1"))
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("p1", None, "SlowPlanner", {"child_graph": "g2"}, [], "g1", "p1"))
    task = asyncio.create_task(loop.run_until_idle())
    await asyncio.sleep(0.05)
    barrier.set()
    await task
    assert captured["planner_status"] == Status.RUNNING
