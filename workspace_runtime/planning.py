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


class ExpansionSpec(BaseModel):
    watches: list[str]


class PlanBatch(BaseModel):
    nodes: list[WorkItem]
    expansions: list[ExpansionSpec] = []


# --------------------------------------------------------------------------- #
# Generic, domain-agnostic planner prompts. The FRAMEWORK provides these; a
# developer never writes a planner prompt. The only variable parts are injected:
# the CATALOG (from the developer's registered tools), the GOAL, and the
# reason-specific CONTEXT (repair error+survivors / expansion watched results).
# --------------------------------------------------------------------------- #
_BASE = """You are the planner for a streaming graph-execution runtime. You compose a
GRAPH of work to achieve a GOAL using ONLY the node types in the CATALOG. You never do
the work yourself — you emit nodes and the runtime runs them.

How to emit:
- Each node has: a batch-local `id`; a `node_type` from the CATALOG; `inputs_kv`
  (a list of {"key","value"} scalar inputs that node type requires); `deps` (ids whose
  output this node consumes); optional `parent` (a local id — omit/null to root a NEW
  independent graph that runs in parallel).
- A node dispatches once all its `deps` are COMPLETE, and reads their outputs at run
  time. To make tools cooperate, make one a `dep` of the next — the CATALOG says what
  each node consumes and produces. Never invent node types or input keys not in the
  CATALOG.
- Emit a BOUNDED batch — do not enumerate an entire deep plan up front. Express depth
  with `expansions` that `watch` the leaf ids whose results should drive the next
  layer; a follow-up planner runs (given those results) when they complete.
- CRUCIAL — use expansion for DISCOVERY: if the sub-tasks can only be known AFTER seeing
  initial results (e.g. "find the top N X, then for EACH one you discover research Y"),
  do NOT guess them. Emit a small discovery layer (e.g. a search+extract that finds the
  items) plus an `expansions` entry that watches its leaf, so the follow-up planner
  plans the next layer from the ACTUAL findings rather than from a guess.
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
You are EXPANDING. A watched leaf completed; the CONTEXT gives the WATCHED RESULTS.
Decide what follow-up work (if any) advances the GOAL given what was found, and emit it
(or emit an empty batch if this line is done).
"""


def _system_prompt(reason) -> str:
    return {"REPAIR": _REPAIR, "EXPANSION": _EXPANSION}.get(reason, _BASE)


def _user_prompt(goal: str, view: dict) -> str:
    from workspace_runtime.nodes import tool_catalog
    reason = view.get("reason")
    if reason == "REPAIR":
        ctx = (f"FAILED (fix these — read the error):\n{view.get('failed')}\n\n"
               f"CANCELLED collateral to rebuild:\n{view.get('cancelled')}\n\n"
               f"SURVIVORS you may reuse (id -> result):\n{view.get('survivors')}")
    elif reason == "EXPANSION":
        ctx = f"WATCHED RESULTS (id -> result):\n{view.get('watched')}"
    else:
        ctx = "(fresh start — no prior work)"
    return (f"GOAL:\n{goal}\n\n"
            f"CATALOG (the only node types you may create):\n{tool_catalog()}\n\n"
            f"CONTEXT:\n{ctx}\n\n"
            f"Emit the next bounded PlanBatch.")


# --------------------------------------------------------------------------- #
# Planner injection. The framework installs its streaming LLM planner by default;
# tests inject deterministic stubs. A developer normally leaves this alone.
# --------------------------------------------------------------------------- #
_PLANNER = None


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
                for kind, obj in parser.feed(ev.text):
                    yield (ExpansionSpec(**obj) if kind == "expansions"
                           else WorkItem(**obj))


class _PlanJsonStream:
    """Incrementally extracts complete objects from a streaming PlanBatch JSON. Scans
    the `nodes` array first, then the `expansions` array, yielding (kind, obj) as each
    object closes -- so both nodes AND expansions stream out live."""

    def __init__(self):
        self.buf = ""
        self.scan = 0
        self.depth = 0
        self.in_str = False
        self.esc = False
        self.elem_start = None
        self.phase = "nodes"          # "nodes" -> "expansions" -> "done"
        self.array_open = False

    def feed(self, chunk: str) -> list:
        self.buf += chunk
        out = []
        while self.phase != "done":
            if not self.array_open:                       # find this phase's array start
                key = '"nodes"' if self.phase == "nodes" else '"expansions"'
                k = self.buf.find(key, self.scan)
                if k == -1:
                    return out
                b = self.buf.find("[", k)
                if b == -1:
                    return out
                self.scan = b + 1
                self.array_open = True
                self.depth = 0
                self.elem_start = None
                self.in_str = False
                self.esc = False
            buf, i, n, closed = self.buf, self.scan, len(self.buf), False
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
                            out.append((self.phase, json.loads(buf[self.elem_start:i + 1])))
                        except Exception:
                            pass
                        self.elem_start = None
                elif c == "]" and self.depth == 0:
                    closed = True
                    i += 1
                    break
                i += 1
            self.scan = i
            if not closed:
                return out                                # need more chunk
            self.array_open = False
            self.phase = "expansions" if self.phase == "nodes" else "done"
        return out
