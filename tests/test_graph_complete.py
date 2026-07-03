from workspace_runtime.events import (
    Status, GraphCreated, AddNode, GraphComplete,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop

async def test_graph_complete_emitted_once_when_all_nodes_terminal():
    ws = Workspace(); loop = EventLoop(ws)
    seen = []
    loop.subscribe(lambda e: seen.append(e.graph_id)
                   if isinstance(e, GraphComplete) else None)
    loop.submit(GraphCreated("g0", "p1"))
    loop.submit(AddNode("a", None, "Tool", {"v": 1}, [], "g0", "p1"))
    loop.submit(AddNode("b", None, "Tool", {"v": 2}, ["a"], "g0", "p1"))
    await loop.run_until_idle()
    assert seen == ["g0"]          # emitted exactly once, after both nodes complete
    assert all(n.status == Status.COMPLETE for n in ws.nodes.values())
