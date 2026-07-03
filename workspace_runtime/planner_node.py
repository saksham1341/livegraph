from __future__ import annotations
from workspace_runtime.nodes import register_node
from workspace_runtime import planning


async def planner_forward(ctx):
    goal = ctx.inputs.get("goal", "")
    view = ctx.inputs.get("view", {})
    produced = planning.get_planner()(goal, view)
    if hasattr(produced, "__aiter__"):
        await _emit_stream(ctx, produced)      # streaming planner (async iterator)
    else:
        _emit_batch(ctx, await produced)       # batch planner (returns a PlanBatch)
    return None


def _emit_batch(ctx, batch):
    """Whole-batch validate-then-emit: every parent/dep ref must resolve before ANY node
    is emitted, so a bad ref fails cleanly instead of stalling a node at PENDING."""
    def exists(ref):
        return ctx.node_exists is not None and ctx.node_exists(ref)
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
    local_to_real: dict[str, str] = {}
    def resolve(ref):
        return local_to_real.get(ref, ref)
    for item in batch.nodes:
        parent = resolve(item.parent) if item.parent else None
        deps = [resolve(d) for d in item.deps]
        local_to_real[item.id] = ctx.add_node(
            item.node_type, item.merged_inputs(), deps=deps, parent=parent)


async def _emit_stream(ctx, stream):
    """Streaming emission: emit each node the instant all its refs are satisfied
    (already-emitted local ids, or pre-existing workspace nodes), buffering the rest and
    draining as refs arrive -- so a node dispatches while later ones still stream. An
    ExpansionPoint is just a node here (deps = the leaves it watches). Unresolved refs at
    end-of-stream are the bad-ref error."""
    local_to_real: dict[str, str] = {}
    pending: list = []

    def exists(ref):
        return ref in local_to_real or (ctx.node_exists is not None and ctx.node_exists(ref))

    def emit(item):
        parent = local_to_real.get(item.parent, item.parent) if item.parent else None
        deps = [local_to_real.get(d, d) for d in item.deps]
        local_to_real[item.id] = ctx.add_node(
            item.node_type, item.merged_inputs(), deps=deps, parent=parent)

    def ready(item):
        refs = list(item.deps) + ([item.parent] if item.parent else [])
        return all(exists(r) for r in refs)

    def drain():
        progressed = True
        while progressed:
            progressed = False
            for item in list(pending):
                if ready(item):
                    emit(item); pending.remove(item); progressed = True

    async for item in stream:
        pending.append(item)
        drain()

    if pending:
        raise ValueError(f"planner stream ended with unresolved refs: "
                         f"{[i.id for i in pending]}")


register_node("Planner", planner_forward)
