"""End-to-end: a scripted planner drives the real research tool graph through the
EventLoop with stubbed backends. Proves dep_results wiring across the pipeline. Offline."""
import pytest
from workspace_runtime.events import Status
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem
import workspace_runtime.planner_node  # registers "Planner"
from research import backends
from research.tools import register_research_tools


@pytest.fixture(autouse=True)
def stub_backends():
    async def s(q):
        return [{"title": "T", "link": f"http://ex/{q}", "snippet": "s"}]
    async def f(url):
        return {"url": url, "text": f"text of {url}"}
    async def l(system, user):
        return "FINAL ANSWER" if "synthesizer" in system.lower() else "facts"
    backends.set_search_backend(s)
    backends.set_fetch_backend(f)
    backends.set_llm_backend(l)
    register_research_tools()
    yield


async def test_two_chains_synthesize_end_to_end():
    async def planner(goal, view):
        if view.get("reason") != "BOOTSTRAP":
            return PlanBatch(nodes=[])
        return PlanBatch(nodes=[
            WorkItem(id="s1", node_type="web_search", inputs={"query": "q1"}),
            WorkItem(id="f1", node_type="fetch", inputs={}, parent="s1", deps=["s1"]),
            WorkItem(id="e1", node_type="extract", parent="f1", deps=["f1"],
                     inputs={"question": "q1?"}),
            WorkItem(id="s2", node_type="web_search", inputs={"query": "q2"}),
            WorkItem(id="f2", node_type="fetch", inputs={}, parent="s2", deps=["s2"]),
            WorkItem(id="e2", node_type="extract", parent="f2", deps=["f2"],
                     inputs={"question": "q2?"}),
            WorkItem(id="syn", node_type="synthesize", deps=["e1", "e2"],
                     inputs={"goal": goal}),
        ])
    planning.set_planner(planner)
    ws = Workspace(); loop = EventLoop(ws); loop.goal = "compare q1 and q2"
    await loop.run_until_idle()

    extracts = [n for n in ws.nodes.values() if n.node_type == "extract"]
    synth = [n for n in ws.nodes.values() if n.node_type == "synthesize"]
    assert len(extracts) == 2 and all(n.status == Status.COMPLETE for n in extracts)
    assert len(synth) == 1 and synth[0].status == Status.COMPLETE
    assert synth[0].result["answer"] == "FINAL ANSWER"
    assert "report" in synth[0].result
