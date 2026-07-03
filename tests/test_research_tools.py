"""Unit tests for the research tool nodes with stubbed (network-free) backends."""
import pytest
from workspace_runtime.nodes import NodeContext, run_node, NODE_IMPLS
from research import backends
from research.tools import (
    register_research_tools, web_search_node, fetch_node, extract_node, synthesize_node,
)


@pytest.fixture(autouse=True)
def stub_backends():
    async def s(q):
        return [{"title": "T1", "link": f"http://ex/{q.replace(' ', '_')}", "snippet": "s"}]
    async def f(url):
        return {"url": url, "text": f"PAGE TEXT for {url}"}
    async def l(system, user):
        return "SYNTH" if "synthesizer" in system.lower() else "FACT-A; FACT-B"
    backends.set_search_backend(s)
    backends.set_fetch_backend(f)
    backends.set_llm_backend(l)
    yield


def ctx(inputs=None, dep_results=None):
    return NodeContext(node_id="x", inputs=inputs or {}, dep_results=dep_results or {},
                       emit=None)


async def test_web_search_shape():
    r = await web_search_node(ctx({"query": "quick sort"}))
    assert r["query"] == "quick sort"
    assert r["results"][0]["link"] == "http://ex/quick_sort"


async def test_fetch_uses_top_search_link():
    search = await web_search_node(ctx({"query": "q"}))
    r = await fetch_node(ctx({}, {"s": search}))
    assert r["url"] == "http://ex/q"
    assert "PAGE TEXT" in r["text"]


async def test_fetch_explicit_url_overrides():
    r = await fetch_node(ctx({"url": "http://direct/"}))
    assert r["url"] == "http://direct/"


async def test_fetch_without_source_fails():
    kind, res = await run_node(fetch_node, ctx({}))
    assert kind == "failed" and "no url" in res


async def test_extract_distills_from_page():
    page = {"url": "http://ex/q", "text": "long text"}
    r = await extract_node(ctx({"question": "why?"}, {"f": page}))
    assert r["source"] == "http://ex/q"
    assert r["facts"] == "FACT-A; FACT-B"


async def test_synthesize_combines_extracts():
    e1 = {"source": "http://a", "facts": "f1"}
    e2 = {"source": "http://b", "facts": "f2"}
    r = await synthesize_node(ctx({"goal": "compare"}, {"e1": e1, "e2": e2}))
    assert r["answer"] == "SYNTH"


async def test_synthesize_without_extracts_fails():
    kind, res = await run_node(synthesize_node, ctx({"goal": "g"}, {}))
    assert kind == "failed" and "no upstream extracts" in res


def test_register_wires_all_four():
    register_research_tools()
    for t in ("web_search", "fetch", "extract", "synthesize"):
        assert t in NODE_IMPLS
