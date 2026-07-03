import pytest
from workspace_runtime.nodes import (
    NodeContext, NODE_IMPLS, register_node, run_node,
)

async def test_tool_echo_completes():
    ctx = NodeContext("n1", {"x": 5}, {}, None)
    status, result = await run_node(NODE_IMPLS["Tool"], ctx)
    assert status == "complete"
    assert result == {"x": 5}

async def test_node_failure_is_caught():
    async def boom(ctx):
        raise ValueError("kaboom")
    register_node("Boom", boom)
    ctx = NodeContext("n1", {}, {}, None)
    status, error = await run_node(NODE_IMPLS["Boom"], ctx)
    assert status == "failed"
    assert "kaboom" in error

async def test_scripted_planner_emits():
    emitted = []
    ctx = NodeContext("p1", {"script": ["m1", "m2"]}, {}, emit=emitted.append)
    status, _ = await run_node(NODE_IMPLS["ScriptedPlanner"], ctx)
    assert status == "complete"
    assert emitted == ["m1", "m2"]

async def test_expansion_point_is_noop():
    ctx = NodeContext("e1", {}, {}, None)
    status, result = await run_node(NODE_IMPLS["ExpansionPoint"], ctx)
    assert status == "complete"
    assert result is None
