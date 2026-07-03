from workspace_runtime.events import GraphCreated, AddNode, NodeComplete, NodeFailed
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.replay import replay, workspace_state_signature

async def test_replay_reproduces_state():
    ws = Workspace()
    loop = EventLoop(ws)
    loop.bootstrap_script = lambda pid, gid: []
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("a", None, "Tool", {"v": 1}, [], "g1", "p1"))
    loop.submit(AddNode("b", None, "Tool", {}, ["a"], "g1", "p1"))
    await loop.run_until_idle()
    loop.submit(NodeFailed("b", "boom"))
    await loop.run_until_idle()
    replayed = replay(list(ws.log))
    assert workspace_state_signature(replayed) == workspace_state_signature(ws)

def test_termination_guard_trips():
    ws = Workspace()
    loop = EventLoop(ws)
    loop.max_events = 3
    for i in range(5):
        loop.submit(GraphCreated(f"g{i}", "p"))
    import asyncio
    try:
        asyncio.run(loop.run_until_idle())
        assert False, "expected RuntimeError"
    except RuntimeError as e:
        assert "budget" in str(e)
