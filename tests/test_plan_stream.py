"""The incremental PlanBatch-JSON parser surfaces each node AND expansion object the
moment it closes, tagged by which array it came from."""
from workspace_runtime.planning import _PlanJsonStream

FULL = ('{"nodes":['
        '{"id":"a","node_type":"web_search","inputs":{},'
        '"inputs_kv":[{"key":"query","value":"x }] tricky"}],"deps":[],"parent":null},'
        '{"id":"b","node_type":"fetch","inputs":{},"inputs_kv":[],"deps":["a"],"parent":"a"}'
        '],"expansions":[{"watches":["b"]}]}')


def test_extracts_first_node_before_second_arrives():
    p = _PlanJsonStream()
    head = FULL.index("},{") + 1                 # boundary right after node 'a'
    g1 = p.feed(FULL[:head])
    assert [obj["id"] for kind, obj in g1] == ["a"]     # 'a' available before 'b' is fed
    g2 = p.feed(FULL[head:])
    assert [obj["id"] for kind, obj in g2 if kind == "nodes"] == ["b"]


def test_char_by_char_extracts_nodes_and_expansions():
    p = _PlanJsonStream()
    got = []
    for ch in FULL:                              # 1 char at a time stresses the FSM
        got.extend(p.feed(ch))
    nodes = [obj for kind, obj in got if kind == "nodes"]
    exps = [obj for kind, obj in got if kind == "expansions"]
    assert [n["id"] for n in nodes] == ["a", "b"]
    assert nodes[0]["inputs_kv"][0]["value"] == "x }] tricky"   # brace-in-string safe
    assert exps == [{"watches": ["b"]}]          # the expansion streamed too, tagged
