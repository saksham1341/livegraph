import asyncio
from workspace_runtime.events import Status, GraphCreated, AddNode
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem
import workspace_runtime.planner_node

async def test_same_batch_parent_resolves():
    async def stub(goal, view):
        return PlanBatch(nodes=[
            WorkItem(id="p", node_type="Tool", inputs={"v": 1}),
            WorkItem(id="c", node_type="Tool", inputs={"v": 2}, parent="p"),
        ])
    planning.set_planner(stub)
    ws = Workspace(); loop = EventLoop(ws); loop.goal = "g"
    await loop.run_until_idle()
    tools = [n for n in ws.nodes.values() if n.node_type == "Tool"]
    assert len(tools) == 2 and all(n.status == Status.COMPLETE for n in tools)
    p = next(n for n in tools if n.result == {"v": 1})
    c = next(n for n in tools if n.result == {"v": 2})
    assert c.graph_id == p.graph_id          # child shares the parent's graph

async def test_unknown_node_type_fails_cleanly_no_hang():
    ws = Workspace(); loop = EventLoop(ws)
    loop.submit(GraphCreated("g0", "p1"))
    loop.submit(AddNode("x", None, "NoSuchType", {}, [], "g0", "p1"))
    await asyncio.wait_for(loop.run_until_idle(), timeout=2.0)   # must NOT hang
    assert ws.nodes["x"].status == Status.FAILED
