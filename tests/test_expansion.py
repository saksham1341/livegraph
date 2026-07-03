from workspace_runtime.events import (
    GraphCreated, AddNode, NeedPlanner,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop

async def test_expansion_point_completion_emits_need_planner():
    ws = Workspace()
    loop = EventLoop(ws)
    demands = []
    loop.subscribe(lambda e: demands.append(e)
                   if isinstance(e, NeedPlanner) else None)
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("leaf", None, "Tool", {"v": 1}, [], "g1", "p1"))
    loop.submit(AddNode("ep", None, "ExpansionPoint", {}, ["leaf"], "g1", "p1"))
    await loop.run_until_idle()
    exp = [d for d in demands if d.reason == "EXPANSION"]
    assert len(exp) == 1
    assert "leaf" in exp[0].scope_hint["watched"]
