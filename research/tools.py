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
    last = None
    for url in links[:4]:                      # real sources 403/paywall; try the next
        try:
            return await backends.fetch_url(url)
        except Exception as exc:               # noqa: BLE001
            last = exc
    raise RuntimeError(f"fetch: all {min(len(links), 4)} sources failed; "
                       f"last={type(last).__name__}: {last}")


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
    return {"answer": answer}


def register_research_tools() -> None:
    """The developer's tool catalog. Each description declares the tool's INTERFACE
    (what it consumes as deps, what it produces) -- the planner composes the graph from
    these; the framework prompt says nothing about research."""
    register_tool(
        "web_search", web_search_node,
        description="Searches the web and returns ranked results. Roots a new research "
                    "line (no deps). Produces {query, results:[{title,link,snippet}]}.",
        inputs={"query": "a focused web search query"})
    register_tool(
        "fetch", fetch_node,
        description="Fetches and cleans the readable text of a source page. Depends on "
                    "a web_search and uses that search's top result link. Produces "
                    "{url, text}.",
        inputs={})
    register_tool(
        "extract", extract_node,
        description="Reads a fetched page and distills the facts relevant to a specific "
                    "sub-question. Depends on a fetch. Produces {source, facts}.",
        inputs={"question": "the specific sub-question to answer from the page"})
    register_tool(
        "synthesize", synthesize_node,
        description="Writes the final answer to the GOAL by combining source extracts. "
                    "Depends on ALL the extract nodes whose findings inform the answer. "
                    "Produces {answer}.",
        inputs={"goal": "the overall goal/question being answered"})
