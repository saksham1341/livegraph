from workspace_runtime.events import GraphCreated, AddNode
from workspace_runtime.workspace import Workspace

def build(deps_map):
    """deps_map: node_id -> (graph_id, [deps]). Creates graphs+nodes."""
    ws = Workspace()
    for gid in {g for g, _ in deps_map.values()}:
        ws.apply(GraphCreated(gid, "p1"))
    for nid, (gid, deps) in deps_map.items():
        ws.apply(AddNode(nid, None, "Tool", {}, deps, gid, "p1"))
    return ws

def test_cone_degenerate_no_consumers():
    ws = build({"a": ("g1", [])})
    assert ws.compute_cone("a") == {"a"}

def test_cone_chain_is_downstream_only():
    ws = build({"a": ("g1", []), "b": ("g1", ["a"]), "c": ("g1", ["b"])})
    assert ws.compute_cone("b") == {"b", "c"}      # 'a' (upstream) excluded

def test_cone_excludes_independent_sibling():
    ws = build({"a": ("g1", []), "sib": ("g1", []), "b": ("g1", ["a"])})
    assert ws.compute_cone("a") == {"a", "b"}      # 'sib' excluded
    assert "sib" not in ws.compute_cone("a")

def test_cone_spans_graphs():
    ws = build({"extract": ("g1", []), "synth": ("g2", ["extract"])})
    assert ws.compute_cone("extract") == {"extract", "synth"}
