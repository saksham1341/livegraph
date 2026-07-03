from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem, set_planner, get_planner

def test_planbatch_validates_and_roundtrips():
    b = PlanBatch(nodes=[
        WorkItem(id="s1", node_type="web_search", inputs={"q": "x"}),
        WorkItem(id="f1", node_type="fetch", inputs={}, deps=["s1"]),
        WorkItem(id="exp", node_type="ExpansionPoint", inputs={}, deps=["f1"]),
    ])
    assert b.nodes[1].deps == ["s1"]
    assert b.nodes[2].node_type == "ExpansionPoint"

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


def test_developer_system_prompt_is_appended_and_resettable():
    planning.set_system_prompt("APP GUIDANCE XYZ")
    for reason in ("BOOTSTRAP", "REPAIR", "EXPANSION"):
        assert "APP GUIDANCE XYZ" in planning._system_prompt(reason)
    planning.set_system_prompt("")                    # empty -> pure framework prompt
    assert "APP GUIDANCE XYZ" not in planning._system_prompt("BOOTSTRAP")
