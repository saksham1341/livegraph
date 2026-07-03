from __future__ import annotations
from workspace_runtime.nodes import register_node
from workspace_runtime import planning
from workspace_runtime.planning import ExpansionSpec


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
    """Whole-batch validate-then-emit: every parent/dep/watch ref must resolve before
    ANY node is emitted, so a bad ref fails cleanly instead of stalling a node at
    PENDING forever."""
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
    for exp in batch.expansions:
        for w in exp.watches:
            check(w)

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


async def _emit_stream(ctx, stream):
    """Streaming emission: emit each node the instant all its refs are satisfied
    (already-emitted local ids, or pre-existing workspace nodes), and buffer the rest,
    draining as refs arrive. So a node dispatches while the planner is still streaming
    later ones. Whatever is still unresolved at end-of-stream is the bad-ref error --
    the same safety net as the batch path, deferred to stream close."""
    local_to_real: dict[str, str] = {}
    pending_nodes: list = []
    pending_exps: list = []

    def exists(ref):
        return ref in local_to_real or (ctx.node_exists is not None and ctx.node_exists(ref))

    def emit(item):
        parent = local_to_real.get(item.parent, item.parent) if item.parent else None
        deps = [local_to_real.get(d, d) for d in item.deps]
        local_to_real[item.id] = ctx.add_node(
            item.node_type, item.merged_inputs(), deps=deps, parent=parent)

    def node_ready(item):
        refs = list(item.deps) + ([item.parent] if item.parent else [])
        return all(exists(r) for r in refs)

    def drain():
        progressed = True
        while progressed:
            progressed = False
            for item in list(pending_nodes):
                if node_ready(item):
                    emit(item); pending_nodes.remove(item); progressed = True
            for exp in list(pending_exps):
                if all(exists(w) for w in exp.watches):
                    ctx.add_expansion_point([local_to_real.get(w, w) for w in exp.watches])
                    pending_exps.remove(exp); progressed = True

    async for item in stream:
        (pending_exps if isinstance(item, ExpansionSpec) else pending_nodes).append(item)
        drain()

    if pending_nodes or pending_exps:
        unresolved = ([i.id for i in pending_nodes]
                      + [w for e in pending_exps for w in e.watches])
        raise ValueError(f"planner stream ended with unresolved refs: {unresolved}")


register_node("Planner", planner_forward)
