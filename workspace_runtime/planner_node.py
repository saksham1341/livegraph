from __future__ import annotations
from workspace_runtime.nodes import register_node
from workspace_runtime import planning

async def planner_forward(ctx):
    goal = ctx.inputs.get("goal", "")
    view = ctx.inputs.get("view", {})
    batch = await planning.get_planner()(goal, view)
    local_to_real: dict[str, str] = {}

    def resolve(ref: str) -> str:
        return local_to_real.get(ref, ref)   # unknown ref = an existing ws node id

    for item in batch.nodes:
        parent = resolve(item.parent) if item.parent else None
        deps = [resolve(d) for d in item.deps]
        real = ctx.add_node(item.node_type, item.inputs, deps=deps, parent=parent)
        local_to_real[item.id] = real

    for exp in batch.expansions:
        ctx.add_expansion_point([resolve(w) for w in exp.watches])
    return None

register_node("Planner", planner_forward)
