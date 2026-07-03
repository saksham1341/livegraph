"""Survey-paper writer on the live dashboard. Developer flow: register the paper tools,
attach a logger, let the dashboard invoke a topic. Open http://127.0.0.1:$DASH_PORT."""
import asyncio, sys, os, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import uvicorn
from workspace_runtime.dashboard.hub import DashboardHub
from workspace_runtime.dashboard.server import make_app, run_goal
from workspace_runtime.events import (
    NeedPlanner, AddNode, NodeComplete, NodeFailed, NodeCancelled, GraphComplete,
)
from paper.tools import register_paper_tools
from workspace_runtime import planning

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOGPATH = os.path.join(ROOT, "paper.log")


def _make_logger(logf):
    types = {}
    def log(msg):
        line = f"[{time.strftime('%H:%M:%S')}] {msg}"
        print(line, flush=True); logf.write(line + "\n"); logf.flush()
    def on(e):
        if isinstance(e, NeedPlanner):
            log(f"planner needed -> {e.reason}")
        elif isinstance(e, AddNode):
            types[e.node_id] = e.node_type
            extra = e.inputs.get("section") or e.inputs.get("query") or ""
            log(f"  + {e.node_type} [{e.node_id}] deps={e.deps}" + (f"  {extra}" if extra else ""))
        elif isinstance(e, NodeComplete):
            log(f"  DONE {types.get(e.node_id, '?')} [{e.node_id}]")
        elif isinstance(e, NodeFailed):
            log(f"  FAIL {types.get(e.node_id, '?')} [{e.node_id}]: {e.error[:90]}")
        elif isinstance(e, NodeCancelled):
            log(f"  cancelled [{e.node_id}]")
        elif isinstance(e, GraphComplete):
            log(f"  graph {e.graph_id} complete")
    return on


def _load_dotenv(name=".env"):
    p = os.path.join(ROOT, name)
    if not os.path.exists(p):
        return
    for line in open(p):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())


async def main():
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except Exception:
        pass
    _load_dotenv()
    register_paper_tools()
    planning.set_system_prompt("")   # pure-I/O for now; put planner guidance here if needed
    hub = DashboardHub()
    current = {"task": None}

    async def on_invoke(goal):
        prev = current["task"]
        if prev and not prev.done():
            prev.cancel()
        hub.reset()
        logf = open(LOGPATH, "w")
        async def _run():
            ws = await run_goal(goal, hub, [_make_logger(logf)])
            saved = [r.result for r in ws.nodes.values()
                     if r.node_type == "save_paper" and r.status.value == "COMPLETE"
                     and isinstance(r.result, dict)]
            if saved:
                print(f"\nPAPER SAVED: {saved[-1]}\n", flush=True)
        current["task"] = asyncio.create_task(_run())

    port = int(os.environ.get("DASH_PORT", "8000"))
    server = uvicorn.Server(uvicorn.Config(make_app(hub, on_invoke),
                                           host="127.0.0.1", port=port, log_level="warning"))
    server_task = asyncio.create_task(server.serve())
    await asyncio.sleep(1.0)
    print(f"\n  Paper writer live at http://127.0.0.1:{port}  — enter a topic and press Run.\n")
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    if args:
        await on_invoke(args[0])
    await server_task


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
