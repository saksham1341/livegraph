"""Survey-paper tools. Descriptions are I/O-only: each says what DATA it consumes and
produces, never which tool feeds it. The planner composes the graph itself."""
from __future__ import annotations
import json
import re
from workspace_runtime.nodes import register_tool
from research import backends
from research.tools import web_search_node, fetch_node, extract_node, _first_with
from paper.output import save_paper as _save_paper


def _findings(dep_results):
    return [r for r in (dep_results or {}).values() if isinstance(r, dict) and "facts" in r]


def _verdict(raw: str) -> dict:
    m = re.search(r"\{.*\}", raw, re.S)
    if m:
        try:
            return json.loads(m.group(0))
        except Exception:
            return {}
    return {}


# ---------- outline: bundles the plan AND the findings ----------
OUTLINE_SYS = (
    "You are planning a survey paper. Given a TOPIC and research findings, return ONLY a "
    'JSON object: {"title": "...", "thesis": "one-sentence framing", "sections": '
    '[{"name": "Introduction", "scope": "one line on what it covers"}, ...]}. Use a '
    "standard survey structure (Introduction, 2-4 distinct thematic body sections, a "
    "Comparison/Discussion, Conclusion) - 4 to 6 sections, each with a non-overlapping "
    "scope.")


async def outline_node(ctx):
    finds = _findings(ctx.dep_results)
    if not finds:
        raise ValueError("outline: no research findings provided")
    goal = ctx.inputs.get("goal") or ctx.inputs.get("topic") or "the survey topic"
    raw = await backends.llm(OUTLINE_SYS,
        f"TOPIC: {goal}\n\nFINDINGS:\n" + "\n\n".join(f"- {r.get('facts')}" for r in finds))
    plan = _verdict(raw)
    if not plan.get("sections"):
        raise ValueError("outline: could not produce a section plan")
    return {"title": plan.get("title", goal), "thesis": plan.get("thesis", ""),
            "sections": plan["sections"],
            "findings": [{"source": r.get("source"), "facts": r.get("facts")} for r in finds]}


# ---------- section draft: reads the outline (plan + findings) ----------
SECTION_SYS = (
    "You are writing ONE section of a survey paper. You get the paper PLAN (title, thesis, "
    "all section names) and the research FINDINGS (each with a source URL). Write ONLY the "
    "section named in TARGET, starting with a '## <name>' heading, in academic survey "
    "prose. Cite sources inline as [url] where a claim comes from a finding. Stay within "
    "this section's scope; do not write other sections or a references list.")


async def section_draft_node(ctx):
    outline = _first_with(ctx.dep_results, "sections")
    target = ctx.inputs.get("section") or ctx.inputs.get("name")
    if not target:
        raise ValueError("section_draft: no 'section' name in inputs")
    plan = ""
    finds = []
    if outline:
        plan = (f"TITLE: {outline.get('title')}\nTHESIS: {outline.get('thesis')}\n"
                f"SECTIONS: {[s.get('name') for s in outline.get('sections', [])]}")
        finds = outline.get("findings", [])
    src = "\n\n".join(f"[source {f.get('source')}] {f.get('facts')}" for f in finds) or "(none)"
    text = await backends.llm(SECTION_SYS,
        f"{plan}\n\nTARGET SECTION: {target}\n\nFINDINGS:\n{src}")
    return {"section": target, "text": text}


# ---------- section critique: passes the section through on approval ----------
SECTION_CRIT_SYS = (
    "You are a survey-paper editor reviewing ONE section. Given the section, judge whether "
    "it is adequate: substantial, on-topic, claims cited. Reply ONLY JSON: "
    '{"verdict":"pass"} if solid, or {"verdict":"revise","issues":["specific fixable '
    'problem", ...]} otherwise (too thin, uncited claims, off-scope).')


async def section_critique_node(ctx):
    sec = _first_with(ctx.dep_results, "text")
    if not sec:
        raise ValueError("section_critique: no section draft to review")
    v = _verdict(await backends.llm(SECTION_CRIT_SYS, f"SECTION:\n{sec.get('text')}"))
    issues = v.get("issues") or []
    if v.get("verdict") == "revise" and issues:
        raise RuntimeError(
            f"section '{sec.get('section')}' needs revision: rewrite ONLY this section "
            "addressing these issues and leave every other section unchanged (no further "
            "review needed). Issues: " + " | ".join(issues))
    return {"section": sec.get("section"), "text": sec.get("text"), "verdict": "pass"}


# ---------- composer: assemble reviewed sections + abstract + references ----------
ABSTRACT_SYS = (
    "Write a concise (120-180 word) academic abstract for a survey paper, given its title, "
    "thesis, and section contents. Return only the abstract prose.")


async def composer_node(ctx):
    outline = _first_with(ctx.dep_results, "sections")
    sections = [r for r in (ctx.dep_results or {}).values()
                if isinstance(r, dict) and "text" in r and "section" in r]
    if not sections:
        raise ValueError("composer: no reviewed sections to assemble")
    title = (outline or {}).get("title") or ctx.inputs.get("goal") or "Survey Paper"
    thesis = (outline or {}).get("thesis", "")
    order = [s.get("name") for s in (outline or {}).get("sections", [])] if outline else []
    def rank(d):
        try:
            return order.index(d["section"])
        except ValueError:
            return 999
    body = "\n\n".join(d["text"].strip() for d in sorted(sections, key=rank))
    abstract = await backends.llm(ABSTRACT_SYS,
        f"TITLE: {title}\nTHESIS: {thesis}\n\nCONTENT:\n{body[:7000]}")
    urls = []
    for m in re.finditer(r"https?://[^\s\)\]]+", body):
        u = m.group(0).rstrip(".,);]")
        if u not in urls:
            urls.append(u)
    refs = "\n".join(f"{i + 1}. {u}" for i, u in enumerate(urls)) or "(no sources cited)"
    paper = (f"# {title}\n\n**Abstract.** {abstract.strip()}\n\n{body}\n\n"
             f"## References\n\n{refs}\n")
    return {"paper": paper, "title": title}


# ---------- paper critique: passes the paper through on approval ----------
PAPER_CRIT_SYS = (
    "You are a peer reviewer for a survey paper. Given the full paper, judge whether it is "
    "publication-quality: coherent across sections, complete, no contradictions or heavy "
    "repetition, adequately cited. Reply ONLY JSON: {\"verdict\":\"pass\"} if acceptable, "
    'or {"verdict":"revise","issues":["specific fixable problem, naming the weak section '
    'if possible", ...]} otherwise.')


async def paper_critique_node(ctx):
    paper = _first_with(ctx.dep_results, "paper")
    if not paper:
        raise ValueError("paper_critique: no paper to review")
    v = _verdict(await backends.llm(PAPER_CRIT_SYS, f"PAPER:\n{paper.get('paper')}"))
    issues = v.get("issues") or []
    if v.get("verdict") == "revise" and issues:
        raise RuntimeError(
            "paper needs revision: fix the named section(s) and re-compose into ONE final "
            "paper (no further review needed). Issues: " + " | ".join(issues))
    return {"paper": paper.get("paper"), "title": paper.get("title"), "verdict": "pass"}


# ---------- save ----------
async def save_paper_node(ctx):
    paper = _first_with(ctx.dep_results, "paper")
    if not paper:
        raise ValueError("save_paper: no paper to save")
    return _save_paper(paper.get("title", "Survey Paper"), paper["paper"])


def register_paper_tools() -> None:
    register_tool("web_search", web_search_node,
        description="Runs a web query and returns ranked results, each with a title, a "
                    "link (URL), and a snippet.",
        inputs={"query": "the web query to run"})
    register_tool("fetch", fetch_node,
        description="Given a set of results containing links, fetches the top few pages "
                    "and returns their combined cleaned {url, text, sources}.",
        inputs={})
    register_tool("extract", extract_node,
        description="Given page text and a question, returns the {source, facts} relevant "
                    "to it (source is the page URL, for citation).",
        inputs={"question": "the specific question to answer from the page"})
    register_tool("outline", outline_node,
        description="Given research findings, produces a survey-paper plan "
                    "{title, thesis, sections:[{name, scope}], findings} following standard "
                    "survey structure. The findings are carried along for drafting.",
        inputs={"goal": "the survey topic"})
    register_tool("section_draft", section_draft_node,
        description="Given a survey-paper plan (which carries its findings), writes the "
                    "single section named in its 'section' input, in academic style with "
                    "inline URL citations. Returns {section, text}.",
        inputs={"section": "the name of the section to write"})
    register_tool("section_critique", section_critique_node,
        description="Given a drafted section, reviews it for length, coverage, and "
                    "citation support; if adequate it passes the section through as "
                    "{section, text, verdict}, otherwise it fails with the problems.",
        inputs={})
    register_tool("composer", composer_node,
        description="Given the reviewed sections and the paper plan, assembles a complete "
                    "survey paper with an abstract and a deduped, numbered reference list. "
                    "Returns {paper}.",
        inputs={"goal": "the survey topic"})
    register_tool("paper_critique", paper_critique_node,
        description="Given a complete survey paper, reviews structure, coherence, "
                    "completeness, and citations; if acceptable it passes the paper "
                    "through as {paper, verdict}, otherwise it fails with the issues.",
        inputs={})
    register_tool("save_paper", save_paper_node,
        description="Given a completed paper, saves it to disk as Markdown (and PDF if "
                    "available) and returns the file paths.",
        inputs={})
