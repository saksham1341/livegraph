"""Research-specialized planner (Bedrock): knows the web_search->fetch->extract->
synthesize tool contract and the REPAIR-reuse rule. Installed via planning.set_planner."""
from __future__ import annotations
import os
import json

RESEARCH_SYSTEM_PROMPT = """You are the planner for a streaming research runtime.
Given a research GOAL, emit a BOUNDED PlanBatch of work using ONLY these node types:

- web_search  inputs_kv=[{"key":"query","value":"<a focused search query>"}]  (roots a new line; parent=null)
- fetch       deps=[<a web_search local id>]                  (fetches its top result; no inputs)
- extract     deps=[<a fetch local id>]   inputs_kv=[{"key":"question","value":"<the sub-question>"}]
- synthesize  deps=[<ALL extract ids>]    inputs_kv=[{"key":"goal","value":"<the overall goal>"}]

IMPORTANT: scalar inputs (query/question/goal) MUST be carried in `inputs_kv` as a
list of {"key","value"} pairs - NOT in `inputs`. Always set the query on every
web_search and the goal on the synthesize node.

Rules:
- Decompose the GOAL into 2-4 INDEPENDENT sub-questions. Each becomes its own root
  graph (parent=null): web_search -> fetch -> extract. Independent lines run in
  parallel and repair stays localized.
- End with exactly ONE synthesize node that deps on EVERY extract id and carries the
  overall goal in inputs.goal.
- Put a real, specific search query on each web_search; put the sub-question on each extract.
- List nodes in dependency order (a node's deps/parent must appear earlier or already exist).
- On a REPAIR view you get `failed` (the node(s) that broke, each with an `error`),
  `cancelled` (collateral to rebuild), and `survivors` (completed results by id). Use
  the `error` to decide HOW to repair (e.g. a different query/source on a bad fetch).
  Re-plan ONLY the failed line, REUSE survivors by depending on their ids directly
  (never redo completed work), and re-issue the final synthesize depending on the
  surviving extract ids plus the new one.
- Emit a single bounded batch; no ExpansionSpecs needed.
"""


async def research_planner(goal, view):
    """Bedrock planner using the research system prompt + structured PlanBatch output."""
    from anthropic import AsyncAnthropicBedrock
    from workspace_runtime.planning import PlanBatch
    region = os.environ.get("AWS_REGION", "us-east-1")
    model = os.environ.get("BEDROCK_MODEL_ID",
                           "us.anthropic.claude-sonnet-4-5-20250929-v1:0")
    client = AsyncAnthropicBedrock(aws_region=region, max_retries=8)
    user = f"GOAL:\n{goal}\n\nWORKSPACE VIEW:\n{view}\n\nEmit the next bounded PlanBatch."
    resp = await client.messages.parse(
        model=model, max_tokens=16000, system=RESEARCH_SYSTEM_PROMPT,
        messages=[{"role": "user", "content": user}], output_format=PlanBatch,
    )
    return resp.parsed_output


class _PlanJsonStream:
    """Incrementally extracts complete objects from the `nodes` array of a streaming
    PlanBatch JSON (arriving as text deltas), so each node can be yielded the moment
    it closes -- long before the full plan finishes generating."""

    def __init__(self):
        self.buf = ""
        self.array_start = None
        self.scan = 0
        self.depth = 0
        self.in_str = False
        self.esc = False
        self.elem_start = None
        self.done = False

    def feed(self, chunk: str) -> list:
        self.buf += chunk
        out = []
        if self.done:
            return out
        if self.array_start is None:                      # locate `"nodes": [` once
            k = self.buf.find('"nodes"')
            if k == -1:
                return out
            b = self.buf.find("[", k)
            if b == -1:
                return out
            self.array_start = b
            self.scan = b + 1
        buf, i, n = self.buf, self.scan, len(self.buf)
        while i < n:
            c = buf[i]
            if self.in_str:
                if self.esc:
                    self.esc = False
                elif c == "\\":
                    self.esc = True
                elif c == '"':
                    self.in_str = False
            elif c == '"':
                self.in_str = True
            elif c == "{":
                if self.depth == 0:
                    self.elem_start = i
                self.depth += 1
            elif c == "}":
                self.depth -= 1
                if self.depth == 0 and self.elem_start is not None:
                    try:
                        out.append(json.loads(buf[self.elem_start:i + 1]))
                    except Exception:
                        pass
                    self.elem_start = None
            elif c == "]" and self.depth == 0:
                self.done = True
                i += 1
                break
            i += 1
        self.scan = i
        return out


async def streaming_research_planner(goal, view):
    """Streaming variant: yields each WorkItem as its object closes in the LLM stream,
    so the runtime dispatches early nodes while later ones are still being generated."""
    from anthropic import AsyncAnthropicBedrock
    from workspace_runtime.planning import PlanBatch, WorkItem
    region = os.environ.get("AWS_REGION", "us-east-1")
    model = os.environ.get("BEDROCK_MODEL_ID",
                           "us.anthropic.claude-sonnet-4-5-20250929-v1:0")
    client = AsyncAnthropicBedrock(aws_region=region, max_retries=8)
    user = f"GOAL:\n{goal}\n\nWORKSPACE VIEW:\n{view}\n\nEmit the next bounded PlanBatch."
    parser = _PlanJsonStream()
    async with client.messages.stream(
        model=model, max_tokens=16000, system=RESEARCH_SYSTEM_PROMPT,
        messages=[{"role": "user", "content": user}], output_format=PlanBatch,
    ) as stream:
        async for ev in stream:
            if ev.type == "text":
                for obj in parser.feed(ev.text):
                    yield WorkItem(**obj)
