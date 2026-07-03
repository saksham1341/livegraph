# Plan 4 — Deep Research showcase (real tools)

Turn `--real`/`--bedrock` from stubbed echo tools into a real research agent:
real web search + fetch + LLM extract/synthesis, planned by a real LLM, on the
live dashboard, with a real failure that self-heals via node-level cone repair.

## Constraints
- `workspace_runtime` stays stdlib-only. Real tools live in a new top-level
  `research/` package (httpx + anthropic-bedrock), registered via `register_node`.
- All node backends are injectable (like the planner hook) so the test suite is
  network-free. Real backends are the default; tests install deterministic stubs.

## Data contract (node result shapes)
- `web_search`  in:`{query}`            -> `{query, results:[{title,link,snippet}]}`
- `fetch`       deps:[web_search]        -> `{url, text}`   (top link unless `inputs.url`)
- `extract`     deps:[fetch] in:`{question}` -> `{source, facts}`  (LLM distill)
- `synthesize`  deps:[all extracts] in:`{goal}` -> `{answer}`      (LLM combine)

## Tasks
1. `research/backends.py` — injectable search/fetch/llm (real: Serper, httpx, Bedrock)
   + `research/tools.py` node impls + `register_research_tools()`. Offline unit tests.
2. `research/prompt.py` — research planner (Bedrock) that knows the tool contract and
   the REPAIR-reuse rule. Offline loop integration test (scripted planner + stub tools).
3. `scripts/research.py` — showcase entrypoint: real question -> live dashboard ->
   real synthesized answer; `--inject-failure` triggers a real cone repair + LLM re-plan.
   Live acceptance run by the controller.
