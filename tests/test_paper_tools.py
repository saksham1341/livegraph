"""Unit tests for the survey-paper tools with stubbed LLM (network-free)."""
import os
from workspace_runtime.nodes import NodeContext, run_node, TOOL_SPECS
from research import backends
from paper.tools import (
    outline_node, section_draft_node, section_critique_node, composer_node,
    paper_critique_node, save_paper_node, register_paper_tools,
)


def ctx(inputs=None, deps=None):
    return NodeContext("x", inputs or {}, deps or {}, emit=None)


def _llm(text):
    async def s(system, user):
        return text
    backends.set_llm_backend(s)


async def test_outline_bundles_plan_and_findings():
    _llm('{"title":"T","thesis":"th","sections":[{"name":"Intro","scope":"s"}]}')
    r = await outline_node(ctx({"goal": "g"}, {"e": {"source": "http://x", "facts": "f1"}}))
    assert r["title"] == "T" and r["sections"][0]["name"] == "Intro"
    assert r["findings"][0]["facts"] == "f1"           # findings carried in the outline


async def test_section_draft_reads_the_outline():
    _llm("## Intro\n\nbody [http://x]")
    outline = {"title": "T", "thesis": "th", "sections": [{"name": "Intro"}],
               "findings": [{"source": "http://x", "facts": "f"}]}
    r = await section_draft_node(ctx({"section": "Intro"}, {"o": outline}))
    assert r["section"] == "Intro" and "body" in r["text"]


async def test_section_critique_passes_through_the_section():
    _llm('{"verdict":"pass"}')
    r = await section_critique_node(ctx({}, {"s": {"section": "Intro", "text": "solid"}}))
    assert r == {"section": "Intro", "text": "solid", "verdict": "pass"}


async def test_section_critique_fails_with_issues():
    _llm('{"verdict":"revise","issues":["too thin"]}')
    kind, res = await run_node(section_critique_node, ctx({}, {"s": {"section": "I", "text": "x"}}))
    assert kind == "failed" and "too thin" in res


async def test_composer_assembles_ordered_with_references():
    _llm("An abstract.")
    outline = {"title": "My Survey", "thesis": "t", "sections": [{"name": "A"}, {"name": "B"}]}
    deps = {"o": outline,
            "a": {"section": "A", "text": "## A\n\naa [http://s1]"},
            "b": {"section": "B", "text": "## B\n\nbb [http://s2]"}}
    r = await composer_node(ctx({"goal": "g"}, deps))
    assert "# My Survey" in r["paper"] and "Abstract" in r["paper"]
    assert "## References" in r["paper"] and "http://s1" in r["paper"] and "http://s2" in r["paper"]
    assert r["paper"].index("## A") < r["paper"].index("## B")   # outline order


async def test_paper_critique_passes_through_the_paper():
    _llm('{"verdict":"pass"}')
    r = await paper_critique_node(ctx({}, {"p": {"paper": "# X\n\ntext", "title": "X"}}))
    assert r["verdict"] == "pass" and "# X" in r["paper"]


async def test_save_paper_writes_markdown(tmp_path, monkeypatch):
    monkeypatch.setenv("PAPER_OUT_DIR", str(tmp_path))
    r = await save_paper_node(ctx({}, {"p": {"paper": "# Title\n\n## Sec\n\ntext", "title": "Title"}}))
    assert "markdown" in r and os.path.exists(r["markdown"])
    assert "# Title" in open(r["markdown"]).read()


def test_register_wires_all_paper_tools():
    register_paper_tools()
    for t in ("outline", "section_draft", "section_critique", "composer",
              "paper_critique", "save_paper"):
        assert t in TOOL_SPECS
