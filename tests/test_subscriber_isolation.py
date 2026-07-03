from workspace_runtime.events import Status, GraphCreated, AddNode
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop

async def test_throwing_subscriber_does_not_crash_the_run():
    ws = Workspace(); loop = EventLoop(ws)
    def boom(e):
        raise RuntimeError("subscriber blew up")
    loop.subscribe(boom)                       # a misbehaving observer
    loop.submit(GraphCreated("g0", "p1"))
    loop.submit(AddNode("a", None, "Tool", {"v": 1}, [], "g0", "p1"))
    await loop.run_until_idle()                # must complete normally
    assert ws.nodes["a"].status == Status.COMPLETE   # runtime unaffected by the throwing subscriber
