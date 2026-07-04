"""Optimistic pending-dep wiring in repair.

The repair view exposes in-flight (RUNNING/PENDING) frontier deps as `pending` so the
healer can optimistically depend on them. If such a wire goes bad (its dep fails or is
cancelled before the new node lands), the new node is born-dead: it is *dropped* (cancelled,
not healed) because whatever killed the dep already owns a repair rebuilding that region
toward the goal.
"""
from workspace_runtime.events import (
    Status, GraphCreated, AddNode, NodeComplete, NodeFailed, NodeCancelled, NeedPlanner,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem
import workspace_runtime.planner_node  # registers "Planner"


_ran = {"OkTool": 0, "OkTool2": 0}


async def _ok(ctx):
    _ran["OkTool"] += 1
    return {"ok": True}


async def _ok2(ctx):
    _ran["OkTool2"] += 1
    return {"ok2": True}


async def _dead(ctx):
    raise RuntimeError("dead-ancestor")


register_node("OkTool", _ok)
register_node("OkTool2", _ok2)
register_node("DeadTool", _dead)


def test_repair_view_exposes_inflight_deps_as_pending():
    """A completed frontier dep is a survivor (with result); an in-flight one is pending
    (no result), offered for optimistic wiring."""
    ws = Workspace()
    for ev in [
        GraphCreated("g1", "P"),
        AddNode("a", None, "OkTool", {"v": 1}, [], "g1", "P"),
        AddNode("p", None, "OkTool", {"q": "x"}, [], "g1", "P"),
        AddNode("b", None, "OkTool", {}, ["a"], "g1", "P"),
        AddNode("c", None, "OkTool", {}, ["b", "p"], "g1", "P"),  # collateral, deps p
    ]:
        ws.apply(ev)
    ws.apply(NodeComplete("a", {"v": 1}))
    ws.apply(NodeFailed("b", "boom"))
    ws.apply(NodeCancelled("c"))                                  # cone = {b, c}
    loop = EventLoop(ws)
    view = loop._planner_view(NeedPlanner("REPAIR", {"cone": ["b", "c"]}))
    assert view["survivors"] == {"a": {"v": 1}}                   # done -> with result
    assert "p" in view["pending"]                                # in-flight -> no result
    assert view["pending"]["p"]["node_type"] == "OkTool"
    assert view["pending"]["p"]["status"] == "PENDING"
    assert "p" not in view["survivors"]


async def test_born_dead_node_is_cancelled_not_repaired():
    """A node that lands wired onto an already-dead dep is dropped (cancelled), never run,
    and does not spawn its own repair."""
    _ran["OkTool"] = 0
    reasons = []

    async def stub(goal, view):
        r = view.get("reason")
        reasons.append(r)
        if r == "BOOTSTRAP":
            return PlanBatch(nodes=[WorkItem(id="a", node_type="DeadTool", inputs={})])
        if r == "REPAIR":
            dead = view["failed"][0]["id"]                        # the FAILED node's id
            return PlanBatch(nodes=[
                WorkItem(id="n", node_type="OkTool", inputs={}, deps=[dead]),
            ])
        return PlanBatch(nodes=[])

    planning.set_planner(stub)
    ws = Workspace(); loop = EventLoop(ws); loop.goal = "g"
    await loop.run_until_idle()

    ns = [r for r in ws.nodes.values() if r.node_type == "OkTool"]
    assert len(ns) == 1
    assert ns[0].status == Status.CANCELLED                       # dropped, not healed
    assert _ran["OkTool"] == 0                                    # never dispatched
    assert reasons.count("REPAIR") == 1                           # one repair, no cascade


async def test_born_dead_drop_cascades_to_descendants():
    """Descendants of a born-dead node are themselves born-dead and cancelled too — the
    drop propagates without any of them running."""
    _ran["OkTool"] = 0
    _ran["OkTool2"] = 0

    async def stub(goal, view):
        r = view.get("reason")
        if r == "BOOTSTRAP":
            return PlanBatch(nodes=[WorkItem(id="a", node_type="DeadTool", inputs={})])
        if r == "REPAIR":
            dead = view["failed"][0]["id"]
            return PlanBatch(nodes=[
                WorkItem(id="n", node_type="OkTool", inputs={}, deps=[dead]),
                WorkItem(id="m", node_type="OkTool2", inputs={}, deps=["n"]),
            ])
        return PlanBatch(nodes=[])

    planning.set_planner(stub)
    ws = Workspace(); loop = EventLoop(ws); loop.goal = "g"
    await loop.run_until_idle()

    n = [r for r in ws.nodes.values() if r.node_type == "OkTool"]
    m = [r for r in ws.nodes.values() if r.node_type == "OkTool2"]
    assert len(n) == 1 and n[0].status == Status.CANCELLED
    assert len(m) == 1 and m[0].status == Status.CANCELLED        # cascaded drop
    assert _ran["OkTool"] == 0 and _ran["OkTool2"] == 0


async def test_normal_cone_cancellation_does_not_misfire():
    """Cancelling an ordinary failure cone (with a downstream collateral node) yields
    exactly one repair and cancels the collateral — the cancel-cascade must not turn
    cone-internal nodes into spurious failures/repairs."""
    reasons = []

    async def stub(goal, view):
        r = view.get("reason")
        reasons.append(r)
        if r == "BOOTSTRAP":
            return PlanBatch(nodes=[
                WorkItem(id="a", node_type="OkTool", inputs={}),
                WorkItem(id="b", node_type="DeadTool", inputs={}, deps=["a"]),
                WorkItem(id="c", node_type="OkTool", inputs={}, deps=["b"]),
            ])
        return PlanBatch(nodes=[])                                # repair: emit nothing

    planning.set_planner(stub)
    ws = Workspace(); loop = EventLoop(ws); loop.goal = "g"
    await loop.run_until_idle()

    assert reasons.count("REPAIR") == 1                           # no spurious repairs
    statuses = sorted(r.status.name for r in ws.nodes.values() if r.node_type == "OkTool")
    assert statuses == ["CANCELLED", "COMPLETE"]                  # a done, c collateral


def test_repair_prompt_shows_pending_guidance_only_when_there_is_pending():
    """The optimistic-wiring guidance must appear only when pending is non-empty, so an
    ordinary repair (no in-flight deps) gets the clean prompt it had before the feature."""
    from workspace_runtime.planning import _user_prompt
    none = {"reason": "REPAIR", "failed": [], "cancelled": [], "survivors": {}, "pending": {}}
    assert "PENDING" not in _user_prompt("g", none)
    some = {"reason": "REPAIR", "failed": [], "cancelled": [], "survivors": {},
            "pending": {"n5": {"node_type": "fetch", "inputs": {}, "status": "RUNNING"}}}
    assert "PENDING" in _user_prompt("g", some)
