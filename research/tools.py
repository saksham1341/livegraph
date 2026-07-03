"""Research tool nodes: web_search -> fetch -> extract -> synthesize.

Each node reads its upstream data from ctx.dep_results and calls an injectable
backend. register_research_tools() wires them into the runtime's NODE_IMPLS."""
from __future__ import annotations
from workspace_runtime.nodes import register_tool
from research import backends

EXTRACT_SYS = (
    "You extract only the facts relevant to a research question from a web page. "
    "Return 3-6 concise bullet points, each a standalone, verifiable fact with no "
    "fluff. If the page has nothing relevant, reply exactly 'No relevant facts.'"
)
SYNTH_SYS = (
    "You are a research synthesizer. Combine the provided source extracts into a "
    "clear, well-structured markdown answer to the GOAL. Cite sources inline by "
    "their URL. Be accurate and concise; do not invent facts beyond the extracts."
)


def _first_with(dep_results, key):
    for r in (dep_results or {}).values():
        if isinstance(r, dict) and key in r:
            return r
    return None


async def web_search_node(ctx):
    query = ctx.inputs.get("query") or ctx.inputs.get("q") or ""
    results = await backends.search(query)
    return {"query": query, "results": results}


async def fetch_node(ctx):
    if ctx.inputs.get("url"):
        return await backends.fetch_url(ctx.inputs["url"])
    search = _first_with(ctx.dep_results, "results")
    links = [r["link"] for r in (search["results"] if search else []) if r.get("link")]
    if not links:
        raise ValueError("fetch: no url in inputs and no upstream search results")
    pages = []
    for url in links[:6]:                       # gather the first few that fetch cleanly
        try:
            pages.append(await backends.fetch_url(url))
        except Exception:                       # noqa: BLE001 - skip 403/paywall/timeout
            continue
        if len(pages) >= 3:
            break
    if not pages:
        raise RuntimeError("fetch: every candidate source failed to load")
    combined = "\n\n".join(f"[source: {p['url']}]\n{p['text']}" for p in pages)
    return {"url": pages[0]["url"], "text": combined,
            "sources": [p["url"] for p in pages]}


async def extract_node(ctx):
    page = _first_with(ctx.dep_results, "text")
    if not page:
        raise ValueError("extract: no upstream fetched page in deps")
    question = ctx.inputs.get("question") or ctx.inputs.get("query") or "the research goal"
    user = (f"RESEARCH QUESTION: {question}\n\nSOURCE URL: {page.get('url')}\n\n"
            f"PAGE TEXT:\n{page.get('text', '')}")
    facts = await backends.llm(EXTRACT_SYS, user)
    return {"source": page.get("url"), "facts": facts}


async def synthesize_node(ctx):
    extracts = [r for r in (ctx.dep_results or {}).values()
                if isinstance(r, dict) and "facts" in r]
    if not extracts:
        raise ValueError("synthesize: no upstream extracts in deps")
    goal = ctx.inputs.get("goal") or ctx.inputs.get("question") or "the research goal"
    blocks = "\n\n".join(f"SOURCE {e.get('source')}:\n{e.get('facts')}" for e in extracts)
    answer = await backends.llm(SYNTH_SYS, f"GOAL: {goal}\n\nSOURCE EXTRACTS:\n{blocks}")
    from research.report import save_report
    return {"answer": answer, **save_report(goal, answer)}


CRITIQUE_SYS = (
    "You are a rigorous research editor. Given a GOAL, a DRAFT report, and the SOURCE "
    "findings it was built from, judge whether the draft is well-supported and covers "
    "the goal. Reply with ONLY a JSON object: {\"verdict\":\"pass\"} if it is solid "
    "and well-grounded, or {\"verdict\":\"revise\",\"gaps\":[\"a specific "
    "sub-question or unsupported claim that more web research would fix\", ...]} if it "
    "needs more work. Be judicious - a solid, well-cited report should pass. Flag only "
    "gaps that additional web research could actually fix."
)


async def critique_node(ctx):
    draft, sources = None, []
    for r in (ctx.dep_results or {}).values():
        if isinstance(r, dict):
            if "answer" in r:
                draft = r["answer"]
            elif "facts" in r:
                sources.append(r.get("facts"))
    if not draft:
        raise ValueError("critique: no draft to review (needs a synthesize dep)")
    goal = ctx.inputs.get("goal") or "the research goal"
    src = "\n\n".join(f"- {f}" for f in sources) or "(no source findings provided)"
    raw = await backends.llm(CRITIQUE_SYS,
                             f"GOAL: {goal}\n\nDRAFT:\n{draft}\n\nSOURCES:\n{src}")
    import json
    import re as _re
    verdict = {}
    m = _re.search(r"\{.*\}", raw, _re.S)
    if m:
        try:
            verdict = json.loads(m.group(0))
        except Exception:
            verdict = {}
    gaps = verdict.get("gaps") or []
    if verdict.get("verdict") == "revise" and gaps:
        raise RuntimeError(
            "draft needs revision: research these gaps and produce ONE final improved "
            "synthesize reusing the surviving extracts (no further review needed). Gaps: "
            + " | ".join(gaps))
    return {"verdict": "pass", "reviewed": True}


def register_research_tools() -> None:
    """Developer tool catalog. Descriptions declare ONLY each tool's I/O contract -- the
    data it consumes and produces -- NOT which tool feeds it. The planner must compose
    the topology itself by matching producers to consumers."""
    register_tool(
        "web_search", web_search_node,
        description="Runs a web query and returns a ranked list of results, each with a "
                    "title, a link (URL), and a snippet.",
        inputs={"query": "the web query to run"})
    register_tool(
        "fetch", fetch_node,
        description="Retrieves the top few web pages from an upstream result set and "
                    "returns their combined cleaned {url, text, sources}. Consumes a "
                    "dependency that provides links.",
        inputs={})
    register_tool(
        "extract", extract_node,
        description="Reads an upstream page's text and returns the {source, facts} "
                    "relevant to a given question.",
        inputs={"question": "the specific question to answer from the page"})
    register_tool(
        "critique", critique_node,
        description="Reviews a draft report against its source findings for unsupported "
                    "claims or missing coverage of the goal, as a final quality gate. "
                    "Depends on the synthesize draft AND the extract findings. If the "
                    "draft is solid it passes; if it needs more research it FAILS with "
                    "the specific gaps (which triggers targeted re-research). Produces "
                    "{verdict}.",
        inputs={"goal": "the overall goal being answered"})
    register_tool(
        "synthesize", synthesize_node,
        description="Combines the findings from its upstream dependencies into a final "
                    "{answer} to the goal.",
        inputs={"goal": "the overall goal/question being answered"})
