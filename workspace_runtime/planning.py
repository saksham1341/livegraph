from __future__ import annotations
from typing import Any
import os
import json
from pydantic import BaseModel


# --- the plan wire format (what a planner emits) --------------------------- #
class KV(BaseModel):
    key: str
    value: str


class WorkItem(BaseModel):
    id: str
    node_type: str
    inputs: dict[str, Any] = {}
    # Structured-output strict schemas cannot populate a free-form dict, so scalar
    # tool inputs travel as typed key/value pairs and are merged into `inputs`.
    inputs_kv: list[KV] = []
    deps: list[str] = []
    parent: str | None = None

    def merged_inputs(self) -> dict:
        return {**self.inputs, **{kv.key: kv.value for kv in self.inputs_kv}}


class PlanBatch(BaseModel):
    nodes: list[WorkItem]


# --------------------------------------------------------------------------- #
# Generic, domain-agnostic planner prompts. The FRAMEWORK provides these; a
# developer never writes a planner prompt. The only variable parts are injected:
# the CATALOG (from the developer's registered tools), the GOAL, and the
# reason-specific CONTEXT (repair error+survivors / expansion watched results).
# --------------------------------------------------------------------------- #
_BASE = """You are the planner for a streaming graph-execution runtime. You compose a
GRAPH of work to achieve a GOAL using the node types in the CATALOG (plus the one
built-in structural type, ExpansionPoint, described below). You never do the work
yourself — you emit nodes and the runtime runs them.

How to emit:
- Each node has: a batch-local `id`; a `node_type` (from the CATALOG, or the built-in
  "ExpansionPoint"); `inputs_kv` (a list of {"key","value"} scalar inputs that node type
  requires); `deps` (ids whose output this node consumes — these MAY reference existing
  workspace nodes); optional `parent` — a LOCAL id from THIS batch only, or omit/null to
  root a NEW independent graph that runs in parallel. NEVER put an existing/prior node id
  in `parent`; to build on a prior result (a survivor, or a watched leaf), reference it
  in `deps`, not `parent`.
- A node dispatches once all its `deps` are COMPLETE, and reads their outputs at run
  time. To make tools cooperate, make one a `dep` of the next — the CATALOG says what
  each node consumes and produces. Never invent node types or input keys not in the
  CATALOG.
- Emit a BOUNDED batch — do not enumerate an entire deep plan up front. To go deeper,
  add an "ExpansionPoint" node (no inputs) whose `deps` are the leaf ids whose results
  should drive the next layer. When those deps complete, a follow-up planner runs — given
  their results — to plan the next layer.
- CRUCIAL — use ExpansionPoint for DISCOVERY: if the sub-tasks can only be known AFTER
  seeing initial results (e.g. "find the top N X, then for EACH one you discover
  research Y"), do NOT guess them. Emit a small discovery layer (e.g. a search+extract
  that finds the items) and an "ExpansionPoint" node depending on its leaf, so the
  follow-up planner plans the next layer from the ACTUAL findings rather than a guess.
- Put INDEPENDENT lines in separate root graphs (parent=null) so they run in parallel
  and a failure only re-plans its own line.
- List nodes in dependency order: a node's `deps`/`parent` must appear earlier in the
  batch or already exist.
"""

_REPAIR = _BASE + """
You are REPAIRING a failure. The CONTEXT gives the FAILED node(s) with their error, the
CANCELLED collateral, and the SURVIVORS (completed results you may reuse). Re-plan ONLY
the failed part; REUSE survivors by depending on their ids — never redo completed work.
Use the error to repair *differently*, not to reproduce the failure.
"""

_EXPANSION = _BASE + """
You are EXPANDING. A watched leaf completed; the CONTEXT gives the WATCHED RESULTS (use
them directly — they are the findings to build on). Emit the follow-up work as NEW root
graphs (parent=null). Reference the watched leaf id only in `deps` if a node needs its
runtime output — never in `parent`. Emit an empty batch if this line is done.
"""


def _system_prompt(reason) -> str:
    base = {"REPAIR": _REPAIR, "EXPANSION": _EXPANSION}.get(reason, _BASE)
    dev = _DEV_PROMPT.strip()
    return base + ("\n\n--- APPLICATION GUIDANCE ---\n" + dev if dev else "")


def _user_prompt(goal: str, view: dict) -> str:
    from workspace_runtime.nodes import tool_catalog
    reason = view.get("reason")
    if reason == "REPAIR":
        ctx = (f"FAILED (fix these — read the error):\n{view.get('failed')}\n\n"
               f"CANCELLED collateral to rebuild:\n{view.get('cancelled')}\n\n"
               f"SURVIVORS you may reuse (id -> result):\n{view.get('survivors')}")
        pending = view.get("pending") or {}
        if pending:   # only surface the optimistic-wiring option when there IS in-flight work
            ctx += ("\n\nPENDING in-flight inputs (id -> {node_type,inputs,status}, no "
                    "result yet). You MAY depend on one if a rebuilt node needs its "
                    "forthcoming output — it is consumed when it completes; if it fails or "
                    "is cancelled the node hung off it is dropped and that region's own "
                    f"repair rebuilds toward the GOAL:\n{pending}")
    elif reason == "EXPANSION":
        ctx = f"WATCHED RESULTS (id -> result):\n{view.get('watched')}"
    else:
        ctx = "(fresh start — no prior work)"
    return (f"GOAL:\n{goal}\n\n"
            f"CATALOG (the tool node types you may create):\n{tool_catalog()}\n\n"
            f"CONTEXT:\n{ctx}\n\n"
            f"Emit the next bounded PlanBatch.")


# --------------------------------------------------------------------------- #
# Planner injection. The framework installs its streaming LLM planner by default;
# tests inject deterministic stubs. A developer normally leaves this alone.
# --------------------------------------------------------------------------- #
_PLANNER = None
_DEV_PROMPT = ""


def set_system_prompt(text: str) -> None:
    """Developer hook: a single guidance string appended to the planner's system prompt
    for EVERY round (bootstrap/repair/expansion). Lets an app steer composition without
    touching tool descriptions or the framework. Empty by default -- fill only if the
    pure-I/O catalog does not compose well on its own."""
    global _DEV_PROMPT
    _DEV_PROMPT = text or ""


def get_system_prompt() -> str:
    return _DEV_PROMPT


def set_planner(fn) -> None:
    global _PLANNER
    _PLANNER = fn


def get_planner():
    return _PLANNER if _PLANNER is not None else streaming_llm_planner


def _client():
    from anthropic import AsyncAnthropicBedrock
    region = os.environ.get("AWS_REGION", "us-east-1")
    return AsyncAnthropicBedrock(aws_region=region, max_retries=8)


def _model() -> str:
    return os.environ.get("BEDROCK_MODEL_ID",
                          "us.anthropic.claude-sonnet-4-5-20250929-v1:0")


async def llm_planner(goal: str, view: dict) -> PlanBatch:
    """Framework LLM planner (batch): authors a graph from CATALOG + GOAL + context."""
    resp = await _client().messages.parse(
        model=_model(), max_tokens=16000,
        system=_system_prompt(view.get("reason")),
        messages=[{"role": "user", "content": _user_prompt(goal, view)}],
        output_format=PlanBatch,
    )
    return resp.parsed_output


async def streaming_llm_planner(goal: str, view: dict):
    """Framework LLM planner (streaming, the default): yields each WorkItem the instant
    its object closes in the model's output, so execution overlaps planning."""
    parser = _PlanJsonStream()
    async with _client().messages.stream(
        model=_model(), max_tokens=16000,
        system=_system_prompt(view.get("reason")),
        messages=[{"role": "user", "content": _user_prompt(goal, view)}],
        output_format=PlanBatch,
    ) as stream:
        async for ev in stream:
            if ev.type == "text":
                for obj in parser.feed(ev.text):
                    yield WorkItem(**obj)


class _PlanJsonStream:
    """Incrementally extracts complete objects from the `nodes` array of a streaming
    PlanBatch JSON (arriving as text deltas), so each node is yielded the moment it
    closes -- long before the full plan finishes generating."""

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
        if self.array_start is None:                       # locate `"nodes": [` once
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
