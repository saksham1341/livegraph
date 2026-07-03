from __future__ import annotations
from workspace_runtime.nodes import register_node
from workspace_runtime import planning

async def planner_forward(ctx):
    goal = ctx.inputs.get("goal", "")
    view = ctx.inputs.get("view", {})
    batch = await planning.get_planner()(goal, view)

    def exists(ref):
        return ctx.node_exists is not None and ctx.node_exists(ref)

    # Validate first (no emission): every parent/dep/watch must reference an id
    # declared earlier in THIS batch, or an existing workspace node. A bad ref
    # raises here (before any AddNode is emitted) so the planner fails cleanly and
    # repair re-plans — instead of silently stalling a node at PENDING forever.
    local_ids: set[str] = set()
    def check(ref):
        if ref not in local_ids and not exists(ref):
            raise ValueError(f"planner referenced unknown id {ref!r}")
    for item in batch.nodes:
        if item.parent is not None:
            check(item.parent)
        for d in item.deps:
            check(d)
        local_ids.add(item.id)
    for exp in batch.expansions:
        for w in exp.watches:
            check(w)

    # Emit
    local_to_real: dict[str, str] = {}
    def resolve(ref):
        return local_to_real.get(ref, ref)
    for item in batch.nodes:
        parent = resolve(item.parent) if item.parent else None
        deps = [resolve(d) for d in item.deps]
        real = ctx.add_node(item.node_type, item.merged_inputs(), deps=deps, parent=parent)
        local_to_real[item.id] = real
    for exp in batch.expansions:
        ctx.add_expansion_point([resolve(w) for w in exp.watches])
    return None

register_node("Planner", planner_forward)
