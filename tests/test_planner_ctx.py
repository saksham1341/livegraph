import asyncio
from workspace_runtime.events import (
    Status, GraphCreated, AddNode, UpdateNode,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node

async def test_parentless_add_mints_graph_owned_by_planner():
    ws = Workspace()
    loop = EventLoop(ws)
    created = {}
    async def rooting_planner(ctx):
        nid = ctx.add_node("Tool", {"v": 1})          # parentless -> new graph
        created["child"] = nid
        return None
    register_node("RootingPlanner", rooting_planner)
    # NOTE: seed graph id deliberately "g0" (not "g1") -- EventLoop.alloc_graph()
    # starts its counter at 0, so the *first* id it ever mints on a fresh
    # EventLoop is "g1". Seeding with "g1" here would collide with that first
    # auto-minted id and make the "freshly minted" assertion below vacuous.
    loop.submit(GraphCreated("g0", "P"))
    loop.submit(AddNode("P", None, "RootingPlanner", {}, [], "g0", "P"))
    await loop.run_until_idle()
    child = created["child"]
    assert ws.nodes[child].status == Status.COMPLETE
    assert ws.nodes[child].result == {"v": 1}
    cg = ws.graph_of(child)
    assert cg != "g0"                                  # a freshly minted graph
    assert ws.owns("P", cg)                            # owned by the planner

async def test_planner_intent_is_add_only_and_write_local():
    ws = Workspace()
    loop = EventLoop(ws)
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("a", None, "Tool", {}, [], "g1", "p1"))       # owned by p1
    # add-only invariant: a planner-tagged non-AddNode intent is rejected outright
    loop.submit(UpdateNode("a", {"inputs": {"x": 9}}, emitter="p2"))
    # write-locality: a foreign AddNode into p1's graph is rejected
    loop.submit(AddNode("b", None, "Tool", {}, [], "g1", "p2"))
    await loop.run_until_idle()
    kinds = [type(e).__name__ for e in loop.rejected]
    assert kinds.count("UpdateNode") == 1     # add-only invariant
    assert kinds.count("AddNode") == 1        # write-locality (foreign AddNode)
