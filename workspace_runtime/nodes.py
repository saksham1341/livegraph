from __future__ import annotations
from dataclasses import dataclass
from typing import Callable, Awaitable

@dataclass
class NodeContext:
    node_id: str
    inputs: dict
    dep_results: dict          # dep node_id -> result
    emit: Callable | None      # planners only; emits intent items
    add_node: Callable | None = None
    add_expansion_point: Callable | None = None
    node_exists: Callable | None = None

NODE_IMPLS: dict[str, Callable[[NodeContext], Awaitable]] = {}

def register_node(node_type: str, fn) -> None:
    NODE_IMPLS[node_type] = fn


# --- developer-facing tool registration (the public API) ------------------- #
TOOL_SPECS: dict[str, dict] = {}


def register_tool(node_type: str, fn, *, description: str, inputs: dict | None = None) -> None:
    """Declare a developer TOOL node type. `description` tells the planner what the tool
    does, which deps it consumes, and what it produces; `inputs` maps each scalar input
    key -> a short description. The tool becomes part of the planner's CATALOG.
    (Framework-internal node types use register_node and are NOT catalogued.)"""
    NODE_IMPLS[node_type] = fn
    TOOL_SPECS[node_type] = {"description": description, "inputs": dict(inputs or {})}


def tool_catalog() -> str:
    """Render the registered developer tools for the planner prompt."""
    if not TOOL_SPECS:
        return "(no tools registered)"
    out = []
    for name, spec in TOOL_SPECS.items():
        inp = ", ".join(f"{k} ({v})" for k, v in spec["inputs"].items()) or "none"
        out.append(f"- {name}: {spec['description']}  [inputs_kv keys: {inp}]")
    return "\n".join(out)

async def run_node(impl, ctx: NodeContext):
    try:
        result = await impl(ctx)
        return ("complete", result)
    except Exception as exc:  # noqa: BLE001 - any node failure becomes a fact
        return ("failed", f"{type(exc).__name__}: {exc}")

# --- built-ins ---
async def _tool_echo(ctx: NodeContext):
    return ctx.inputs

async def _narrator(ctx: NodeContext):
    return None

async def _expansion_point(ctx: NodeContext):
    return None

async def _scripted_planner(ctx: NodeContext):
    for item in ctx.inputs.get("script", []):
        ctx.emit(item)
    return None

register_node("Tool", _tool_echo)
register_node("Narrator", _narrator)
register_node("ExpansionPoint", _expansion_point)
register_node("ScriptedPlanner", _scripted_planner)
