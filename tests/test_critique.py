"""The critique quality-gate: passes a solid draft, FAILS (with the gaps) on a weak one
so the runtime re-researches. All stubbed -- network-free."""
import pytest
from workspace_runtime.nodes import NodeContext, run_node
from research import backends
from research.tools import critique_node


def ctx(inputs=None, deps=None):
    return NodeContext("c", inputs or {}, deps or {}, emit=None)


def _llm(text):
    async def stub(system, user):
        return text
    backends.set_llm_backend(stub)


async def test_critique_passes_on_solid_draft():
    _llm('{"verdict":"pass"}')
    r = await critique_node(ctx({"goal": "g"}, {"s": {"answer": "solid draft"}, "e": {"facts": "f"}}))
    assert r["verdict"] == "pass"


async def test_critique_fails_with_gaps():
    _llm('my review: {"verdict":"revise","gaps":["missing cost analysis","claim Z unsupported"]}')
    kind, res = await run_node(critique_node, ctx({"goal": "g"},
                               {"s": {"answer": "thin"}, "e": {"facts": "f"}}))
    assert kind == "failed"
    assert "missing cost analysis" in res and "claim Z unsupported" in res


async def test_critique_needs_a_draft():
    _llm('{"verdict":"pass"}')
    kind, res = await run_node(critique_node, ctx({"goal": "g"}, {"e": {"facts": "f"}}))
    assert kind == "failed" and "no draft" in res


async def test_critique_is_lenient_on_unparseable_output():
    _llm("looks good to me, no JSON here")
    r = await critique_node(ctx({"goal": "g"}, {"s": {"answer": "draft"}}))
    assert r["verdict"] == "pass"        # never fail spuriously
