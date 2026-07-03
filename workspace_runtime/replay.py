from __future__ import annotations
from workspace_runtime.workspace import Workspace

def replay(log: list) -> Workspace:
    ws = Workspace()
    for event in log:
        ws.apply(event)
    return ws

def workspace_state_signature(ws: Workspace):
    nodes = tuple(sorted(
        (n.node_id, n.graph_id, n.node_type, n.status.value, n.owner_id,
         repr(n.result), n.error)
        for n in ws.nodes.values()))
    graphs = tuple(sorted((g, tuple(sorted(members)))
                          for g, members in ws.graphs.items()))
    owners = tuple(sorted((g, o[0], o[1]) for g, o in ws.owners.items()))
    revdeps = tuple(sorted((k, tuple(sorted(v)))
                           for k, v in ws.rev_deps.items()))
    remaining = tuple(sorted(ws.remaining_deps.items()))
    return (nodes, graphs, owners, revdeps, remaining)
