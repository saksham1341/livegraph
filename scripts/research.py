"""Deep Research showcase (Plan 4): a real question, planned by a real LLM, executed
with real web search + fetch + LLM extract/synthesis, on the live dashboard. Repair
self-heals on a real plan.

  uv run python scripts/research.py "your question"
  uv run python scripts/research.py --inject-failure "your question"

Needs .env with SERPER_API_KEY + AWS Bedrock creds. Open http://127.0.0.1:$DASH_PORT.
"""
import asyncio, sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import uvicorn
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime import planning
import workspace_runtime.planner_node  # registers "Planner"
from workspace_runtime.dashboard.hub import DashboardHub
from workspace_runtime.dashboard.server import make_app
from research.tools import register_research_tools
from research import backends
import time
from workspace_runtime.events import (
    NeedPlanner, AddNode, NodeComplete, NodeFailed, NodeCancelled, GraphComplete,
)


def _make_logger(ws, logf):
    def log(msg):
        line = f"[{time.strftime('%H:%M:%S')}] {msg}"
        print(line, flush=True)
        logf.write(line + "\n"); logf.flush()
    def on(e):
        if isinstance(e, NeedPlanner):
            log(f"planner needed -> {e.reason}")
        elif isinstance(e, AddNode):
            extra = f"  q={e.inputs.get('query')!r}" if e.inputs.get("query") else ""
            log(f"  + {e.node_type} [{e.node_id}] deps={e.deps}{extra}")
        elif isinstance(e, NodeComplete):
            t = ws.nodes[e.node_id].node_type if e.node_id in ws.nodes else "?"
            log(f"  DONE {t} [{e.node_id}]")
        elif isinstance(e, NodeFailed):
            t = ws.nodes[e.node_id].node_type if e.node_id in ws.nodes else "?"
            log(f"  FAIL {t} [{e.node_id}]: {e.error[:90]}")
        elif isinstance(e, NodeCancelled):
            log(f"  cancelled [{e.node_id}]")
        elif isinstance(e, GraphComplete):
            log(f"  graph {e.graph_id} complete")
    return on


def _load_dotenv(name=".env"):
    p = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), name)
    if not os.path.exists(p):
        return
    for line in open(p):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())


def _inject_first_extract_failure():
    """Fail the first extract call once (a realistic model hiccup), then heal. The
    failure is real to the runtime; only the trigger is controlled so the demo is
    reliable. The cone repair and the LLM re-plan around survivors are genuine.
    Targets extract (a single LLM call) rather than fetch, whose multi-source
    fallback would otherwise mask an injected failure."""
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
    inject = "--inject-failure" in sys.argv
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    question = args[0] if args else (
        "What are the practical tradeoffs between quicksort, mergesort, and heapsort?")

    register_research_tools()
    if inject:
        _inject_first_extract_failure()

    hub = DashboardHub()
    ws = Workspace(); loop = EventLoop(ws); loop.max_events = 400  # hard backstop against any repair storm
    loop.subscribe(hub.publish)
    logf = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                             "research.log"), "w")
    loop.subscribe(_make_logger(ws, logf))
    loop.goal = question
    # NOTE: the developer does NOT choose or configure a planner. The framework's
    # generic streaming planner runs by default -- it reads the registered tool
    # catalog + the goal and composes the graph itself.

    port = int(os.environ.get("DASH_PORT", "8000"))
    config = uvicorn.Config(make_app(hub), host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    server_task = asyncio.create_task(server.serve())
    await asyncio.sleep(1.0)
    print(f"\n  RESEARCH: {question}")
    print(f"  Dashboard live at http://127.0.0.1:{port}  — open it to watch the plan build.")
    if inject:
        print("  (--inject-failure: one source will fail; watch the runtime re-plan around it.)")
    print("  Planning + researching (real web + LLM, ~1-2 min)...\n")
    await loop.run_until_idle()

    answers = [r.result["answer"] for r in ws.nodes.values()
               if r.node_type == "synthesize" and r.status.value == "COMPLETE"
               and isinstance(r.result, dict) and "answer" in r.result]
    print("\n" + "=" * 70)
    if answers:
        answer_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                   "research_answer.md")
        with open(answer_path, "w") as fh:
            fh.write(f"# {question}\n\n{answers[-1]}\n")
        print("SYNTHESIZED ANSWER (also saved to research_answer.md):\n")
        print(answers[-1])
    else:
        print("No synthesized answer (run did not reach a completed synthesize node).")
    print("=" * 70)
    print("\n  Dashboard still serving the final state — Ctrl-C to exit.")
    await server_task


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
