from __future__ import annotations
from typing import Any
from pydantic import BaseModel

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

SYSTEM_PROMPT = """You are a planner node in a streaming execution runtime.
Given a GOAL and a workspace VIEW, emit a BOUNDED batch of work as a PlanBatch.

Rules:
- Each node has a planner-local `id` unique within this batch, a `node_type`, an
  `inputs` dict, `deps` (local ids or existing workspace node ids it consumes),
  and an optional `parent` (a local id; omit/null to root a new independent graph).
- Emit a BOUNDED batch. Do NOT enumerate the whole plan. Express depth by adding
  ExpansionSpec entries that `watch` the leaf ids whose results should drive the
  next planning layer — a follow-up planner runs when they complete.
- Independent sub-tasks should be separate root graphs (parent = null) so they run
  in parallel and repair stays localized.
- Use only node_types available in this workspace (see the VIEW).
- List nodes in dependency order: a node's `deps`/`parent` must appear earlier in
  the batch (or already exist in the workspace VIEW).
"""

_PLANNER = None

def set_planner(fn) -> None:
    global _PLANNER
    _PLANNER = fn

def get_planner():
    return _PLANNER if _PLANNER is not None else anthropic_planner

async def anthropic_planner(goal: str, view: dict) -> PlanBatch:
    from anthropic import AsyncAnthropic
    client = AsyncAnthropic()
    user = (
        f"GOAL:\n{goal}\n\n"
        f"WORKSPACE VIEW (available node types, current scope, and — for repair — "
        f"the cancelled work and surviving results you may depend on):\n{view}\n\n"
        f"Emit the next bounded PlanBatch."
    )
    resp = await client.messages.parse(
        model="claude-opus-4-8",
        max_tokens=16000,
        thinking={"type": "adaptive"},
        system=SYSTEM_PROMPT,
        messages=[{"role": "user", "content": user}],
        output_format=PlanBatch,
    )
    return resp.parsed_output


async def bedrock_planner(goal: str, view: dict) -> PlanBatch:
    """Same planner via Amazon Bedrock (uses the AWS credential chain + AWS_REGION)."""
    import os
    from anthropic import AsyncAnthropicBedrock
    region = os.environ.get("AWS_REGION", "us-east-1")
    model = os.environ.get("BEDROCK_MODEL_ID", "anthropic.claude-opus-4-8")
    client = AsyncAnthropicBedrock(aws_region=region)
    user = (
        f"GOAL:\n{goal}\n\nWORKSPACE VIEW (available node types, current scope, and — "
        f"for repair — the cancelled work and surviving results you may depend on):\n{view}\n\n"
        f"Emit the next bounded PlanBatch."
    )
    resp = await client.messages.parse(
        model=model,
        max_tokens=16000,
        system=SYSTEM_PROMPT,
        messages=[{"role": "user", "content": user}],
        output_format=PlanBatch,
    )
    return resp.parsed_output
