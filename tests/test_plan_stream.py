"""The incremental PlanBatch-JSON parser surfaces each node object the moment it closes,
before later ones arrive. (ExpansionPoints are ordinary nodes -- no special parsing.)"""
from workspace_runtime.planning import _PlanJsonStream

FULL = ('{"nodes":['
        '{"id":"a","node_type":"web_search","inputs":{},'
        '"inputs_kv":[{"key":"query","value":"x }] tricky"}],"deps":[],"parent":null},'
        '{"id":"b","node_type":"fetch","inputs":{},"inputs_kv":[],"deps":["a"],"parent":"a"}'
        ']}')


def test_extracts_first_node_before_second_arrives():
    p = _PlanJsonStream()
    head = FULL.index("},{") + 1
    g1 = p.feed(FULL[:head])
    assert [g["id"] for g in g1] == ["a"]
    g2 = p.feed(FULL[head:])
    assert [g["id"] for g in g2] == ["b"]
    assert g2[0]["deps"] == ["a"]


def test_char_by_char_stream_is_robust():
    p = _PlanJsonStream()
    got = []
    for ch in FULL:
        got.extend(p.feed(ch))
    assert [g["id"] for g in got] == ["a", "b"]
    assert got[0]["inputs_kv"][0]["value"] == "x }] tricky"
