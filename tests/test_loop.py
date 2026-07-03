from workspace_runtime.events import GraphCreated, AddNode
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop

async def test_events_applied_in_order_and_notified():
    ws = Workspace()
    loop = EventLoop(ws)
    seen = []
    loop.subscribe(lambda e: seen.append(type(e).__name__))
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("n1", None, "Tool", {}, ["missing"], "g1", "p1"))
    await loop.run_until_idle()
    assert seen == ["GraphCreated", "AddNode"]
    assert [type(e).__name__ for e in ws.log] == ["GraphCreated", "AddNode"]
    assert "n1" in ws.nodes

def test_alloc_ids_monotonic():
    loop = EventLoop(Workspace())
    assert loop.alloc_graph() == "g1"
    assert loop.alloc_graph() == "g2"
    assert loop.alloc_node() == "n1"
