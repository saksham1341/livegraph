"""Streaming planner emission: a planner that yields WorkItems incrementally has each
node emitted the instant its refs resolve, so execution overlaps planning."""
import asyncio
from workspace_runtime.events import Status
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime import planning
from workspace_runtime.planning import WorkItem
from workspace_runtime.nodes import register_node
import workspace_runtime.planner_node  # registers "Planner"


async def test_streaming_node_dispatches_before_stream_ends():
    # 'a' runs and sets this event; the planner refuses to yield 'b' until it does.
    # If emission were NOT incremental, 'a' would never be emitted (the planner would
    # await the whole generator, which blocks here) -> run_until_idle deadlocks ->
    # wait_for times out. So passing PROVES a node dispatched mid-stream.
    ran_a = asyncio.Event()
    async def tool_a(ctx):
        ran_a.set()
        return {"who": "A"}
    register_node("ToolA", tool_a)

    async def streaming(goal, view):                       # async generator -> streaming
        yield WorkItem(id="a", node_type="ToolA", inputs={})
        await asyncio.wait_for(ran_a.wait(), timeout=3)    # only proceeds if 'a' ran
        yield WorkItem(id="b", node_type="Tool", inputs={"v": 2}, deps=["a"])
    planning.set_planner(streaming)

    ws = Workspace(); loop = EventLoop(ws); loop.goal = "g"
    await asyncio.wait_for(loop.run_until_idle(), timeout=5)

    done = {tuple(sorted(r.result.items())) for r in ws.nodes.values()
            if r.status == Status.COMPLETE and isinstance(r.result, dict)}
    assert (("who", "A"),) in done
    assert (("v", 2),) in done


async def test_streaming_buffers_forward_refs():
    # consumer 'b' is yielded BEFORE its dep 'a' -> must buffer, then emit when 'a' lands
    async def streaming(goal, view):
        yield WorkItem(id="b", node_type="Tool", inputs={"v": 2}, deps=["a"])
        yield WorkItem(id="a", node_type="Tool", inputs={"v": 1})
    planning.set_planner(streaming)

    ws = Workspace(); loop = EventLoop(ws); loop.goal = "g"
    await asyncio.wait_for(loop.run_until_idle(), timeout=5)

    a = next(r for r in ws.nodes.values() if r.result == {"v": 1})
    b = next(r for r in ws.nodes.values() if r.result == {"v": 2})
    assert a.status == Status.COMPLETE and b.status == Status.COMPLETE
    assert a.node_id in b.deps          # wired to a's REAL id, not the local "a"


async def test_streaming_unresolved_ref_fails_planner():
    calls = {"n": 0}
    async def streaming(goal, view):
        calls["n"] += 1
        if calls["n"] == 1:                                # bootstrap: dangling ref
            yield WorkItem(id="b", node_type="Tool", inputs={"v": 2}, deps=["ghost"])
        # repair call: empty stream (yield nothing) so we don't storm
    planning.set_planner(streaming)

    ws = Workspace(); loop = EventLoop(ws); loop.goal = "g"
    await asyncio.wait_for(loop.run_until_idle(), timeout=5)

    planners = [r for r in ws.nodes.values() if r.node_type == "Planner"]
    assert any(r.status == Status.FAILED for r in planners)      # bad ref -> clean fail
    assert not any(getattr(r, "result", None) == {"v": 2} for r in ws.nodes.values())
