import asyncio
from workspace_runtime.events import (
    Status, GraphCreated, AddNode, NodeComplete, NodeFailed, NeedPlanner,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node

async def _fail(ctx):
    raise RuntimeError("boom")
register_node("FailTool", _fail)

async def _held_planner(ctx):
    for item in ctx.inputs.get("script", []):
        ctx.emit(item)
    await asyncio.sleep(0.05)     # stay RUNNING (live owner) while child fails
    return None
register_node("HeldPlanner", _held_planner)

def fresh():
    ws = Workspace()
    loop = EventLoop(ws)
    loop.bootstrap_script = lambda pid, gid: []
    return ws, loop

async def test_failure_cancels_cone_only():
    ws, loop = fresh()
    loop.submit(GraphCreated("g1", "P"))
    loop.submit(AddNode("P", None, "ScriptedPlanner", {"script": [
        AddNode("a", "P", "Tool", {}, [], "g1", "P"),
        AddNode("b", "P", "FailTool", {}, ["a"], "g1", "P"),
        AddNode("c", "P", "Tool", {}, ["b"], "g1", "P"),
        AddNode("sib", "P", "Tool", {}, [], "g1", "P"),
    ]}, [], "g1", "P"))
    await loop.run_until_idle()
    assert ws.nodes["a"].status == Status.COMPLETE       # upstream preserved
    assert ws.nodes["sib"].status == Status.COMPLETE     # independent sibling preserved
    assert ws.nodes["b"].status == Status.FAILED         # the failure
    assert ws.nodes["c"].status == Status.CANCELLED      # downstream cancelled

async def test_repair_dispatches_replacement_planner():
    ws, loop = fresh()
    seen = []
    loop.subscribe(lambda e: seen.append(e.reason)
                   if isinstance(e, NeedPlanner) else None)
    loop.submit(GraphCreated("g1", "P"))
    loop.submit(AddNode("P", None, "ScriptedPlanner", {"script": [
        AddNode("a", "P", "FailTool", {}, [], "g1", "P"),
    ]}, [], "g1", "P"))
    await loop.run_until_idle()
    assert "REPAIR" in seen

async def test_repair_waits_for_live_owner():
    ws, loop = fresh()
    loop.submit(GraphCreated("g1", "P"))
    loop.submit(AddNode("P", None, "HeldPlanner", {"script": [
        AddNode("f", "P", "FailTool", {}, [], "g1", "P"),
    ]}, [], "g1", "P"))
    task = asyncio.create_task(loop.run_until_idle())
    await asyncio.sleep(0.02)               # f has failed; P still sleeping (live)
    assert loop.pending_repairs != []       # repair queued while owner is live
    await task
    assert loop.pending_repairs == []        # drained after P goes dormant
