from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem, ExpansionSpec, set_planner, get_planner

def test_planbatch_validates_and_roundtrips():
    b = PlanBatch(
        nodes=[
            WorkItem(id="s1", node_type="web_search", inputs={"q": "x"}),
            WorkItem(id="f1", node_type="fetch", inputs={}, deps=["s1"]),
        ],
        expansions=[ExpansionSpec(watches=["f1"])],
    )
    assert b.nodes[1].deps == ["s1"]
    assert b.expansions[0].watches == ["f1"]

def test_planner_hook_is_injectable():
    async def stub(goal, view):
        return PlanBatch(nodes=[WorkItem(id="n", node_type="Tool", inputs={"g": goal})])
    set_planner(stub)
    assert get_planner() is stub

def test_default_planner_is_the_framework_streaming_planner():
    # with no override installed, the framework's generic streaming planner is used
    import workspace_runtime.planning as pl
    pl._PLANNER = None
    assert get_planner() is planning.streaming_llm_planner
