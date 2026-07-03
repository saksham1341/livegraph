"""Live dashboard. Default: a deterministic self-healing DEMO (no API key needed).
`--real`: use the real Anthropic planner (needs credentials).
Run: uv run python scripts/run_dashboard.py      (then open http://127.0.0.1:{port})
     uv run python scripts/run_dashboard.py --real
"""
import asyncio, sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import uvicorn
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node, register_tool
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem
import workspace_runtime.planner_node
from workspace_runtime.dashboard.hub import DashboardHub
from workspace_runtime.dashboard.server import make_app

def _load_dotenv(name=".env"):
    p = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), name)
    if not os.path.exists(p):
        return
    for line in open(p):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())

async def _slow_echo(ctx):
    await asyncio.sleep(0.6)
    return ctx.inputs
async def _slow_fail(ctx):
    await asyncio.sleep(0.6)
    raise RuntimeError("source timed out")

def install_tools():
    # demo echo-tools; registered with descriptions so the real LLM planner has a catalog
    register_tool("web_search", _slow_echo,
                  description="Searches the web (echo stub). Roots a line. Produces {label}.",
                  inputs={"query": "search query"})
    for t in ("fetch", "extract", "synthesize"):
        register_tool(t, _slow_echo, description=f"{t} step (echo stub).", inputs={})
    register_node("Tool", _slow_echo)
    register_node("FailTool", _slow_fail)

def label_of(res):
    return res.get("label") if isinstance(res, dict) else None

def demo_planner_factory():
    async def demo_planner(goal, view):
        if view.get("reason") == "REPAIR":
            surv = view["survivors"]
            sb = next((r for r, res in surv.items() if label_of(res) == "searchB"), None)
            if sb is None:
                return PlanBatch(nodes=[])
            return PlanBatch(nodes=[
                WorkItem(id="fetchB2",   node_type="fetch",   inputs={"label": "fetchB (recovered)"}, deps=[sb]),
                WorkItem(id="extractB2", node_type="extract", inputs={"label": "extractB (recovered)"}, parent="fetchB2", deps=["fetchB2"]),
                WorkItem(id="synthB2",   node_type="synthesize", inputs={"label": "synthesis-B"}, deps=["extractB2"]),
            ])
        return PlanBatch(nodes=[
            WorkItem(id="searchA", node_type="web_search", inputs={"label": "searchA"}),
            WorkItem(id="fetchA",  node_type="fetch",      inputs={"label": "fetchA"},  parent="searchA", deps=["searchA"]),
            WorkItem(id="extractA",node_type="extract",    inputs={"label": "extractA"},parent="fetchA",  deps=["fetchA"]),
            WorkItem(id="synthA",  node_type="synthesize", inputs={"label": "synthesis-A"}, deps=["extractA"]),
            WorkItem(id="searchB", node_type="web_search", inputs={"label": "searchB"}),
            WorkItem(id="fetchB",  node_type="FailTool",   inputs={"label": "fetchB"},  parent="searchB", deps=["searchB"]),
            WorkItem(id="extractB",node_type="extract",    inputs={"label": "extractB"},parent="fetchB",  deps=["fetchB"]),
            WorkItem(id="synthB",  node_type="synthesize", inputs={"label": "synthesis-B"}, deps=["extractB"]),
        ])
    return demo_planner

async def main():
    real = "--real" in sys.argv
    hub = DashboardHub()
    ws = Workspace(); loop = EventLoop(ws); loop.max_events = 3000
    loop.subscribe(hub.publish)
    install_tools()
    research_goal = ("Compare three sorting algorithms -- quicksort, mergesort, and "
                     "heapsort -- on time complexity and one real-world use of each.")
    if real or "--bedrock" in sys.argv:
        _load_dotenv()
        loop.goal = research_goal
        # No planner is set here: the framework's generic streaming planner runs by
        # default and composes the graph from the registered tool catalog + the goal.
    else:
        loop.goal = "Two parallel research lines with one failing source."
        planning.set_planner(demo_planner_factory())
    port = int(os.environ.get("DASH_PORT", "8000"))
    config = uvicorn.Config(make_app(hub), host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    server_task = asyncio.create_task(server.serve())
    await asyncio.sleep(1.0)
    print(f"\n  Dashboard live at http://127.0.0.1:{port}  — open it now.")
    print("  Starting the run in 4s (open the page first to watch it build live)...\n")
    await asyncio.sleep(4.0)
    await loop.run_until_idle()
    print("  Run complete. Dashboard still serving the final state — Ctrl-C to exit.")
    await server_task

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
