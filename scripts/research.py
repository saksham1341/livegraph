"""Deep Research showcase (goal-driven dashboard).

  uv run python scripts/research.py                 # open the dashboard, type a goal
  uv run python scripts/research.py "your question"  # also auto-invokes that goal
  uv run python scripts/research.py --inject-failure ...

The developer's job here is only: register the tools, attach a listener (logger), and
let the framework dashboard invoke goals. Open http://127.0.0.1:$DASH_PORT.
"""
import asyncio, sys, os, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import uvicorn
from workspace_runtime.dashboard.hub import DashboardHub
from workspace_runtime.dashboard.server import make_app, run_goal
from workspace_runtime.events import (
    NeedPlanner, AddNode, NodeComplete, NodeFailed, NodeCancelled, GraphComplete,
)
from research.tools import register_research_tools
from research import backends

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOGPATH = os.path.join(ROOT, "research.log")
ANSWERPATH = os.path.join(ROOT, "research_answer.md")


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
            extra = f"  q={e.inputs.get('query')!r}" if e.inputs.get("query") else ""
            log(f"  + {e.node_type} [{e.node_id}] deps={e.deps}{extra}")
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


def _inject_first_extract_failure():
    """Fail the first extract call once (a realistic model hiccup), then heal -- the
    cone repair and LLM re-plan around survivors are genuine."""
    from research.tools import EXTRACT_SYS
    real = backends._llm
    state = {"tripped": False}
    async def flaky(system, user):
        if not state["tripped"] and system == EXTRACT_SYS:
            state["tripped"] = True
            raise RuntimeError("extract model unavailable (injected)")
        return await real(system, user)
    backends.set_llm_backend(flaky)


async def main():
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except Exception:
        pass
    _load_dotenv()
    register_research_tools()                       # 1. register the tools
    if "--inject-failure" in sys.argv:
        _inject_first_extract_failure()

    hub = DashboardHub()
    current = {"task": None}

    async def on_invoke(goal):                      # 3. invoke with a goal (from the UI)
        prev = current["task"]
        if prev and not prev.done():
            prev.cancel()
        hub.reset()
        logf = open(LOGPATH, "w")
        async def _run():
            ws = await run_goal(goal, hub, [_make_logger(logf)])   # 2. attach listener
            answers = [r.result["answer"] for r in ws.nodes.values()
                       if r.node_type == "synthesize" and r.status.value == "COMPLETE"
                       and isinstance(r.result, dict) and "answer" in r.result]
            if answers:
                with open(ANSWERPATH, "w") as fh:
                    fh.write(f"# {goal}\n\n{answers[-1]}\n")
                print("\nSYNTHESIZED ANSWER (saved to research_answer.md):\n", flush=True)
                print(answers[-1], flush=True)
        current["task"] = asyncio.create_task(_run())

    port = int(os.environ.get("DASH_PORT", "8000"))
    server = uvicorn.Server(uvicorn.Config(make_app(hub, on_invoke),
                                           host="127.0.0.1", port=port, log_level="warning"))
    server_task = asyncio.create_task(server.serve())
    await asyncio.sleep(1.0)
    print(f"\n  Dashboard live at http://127.0.0.1:{port}  — enter a goal and press Run.\n")
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    if args:                                         # optional: auto-invoke a CLI goal
        await on_invoke(args[0])
    await server_task


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
