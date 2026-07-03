"""Manual smoke test: runs the REAL Anthropic planner. Requires ANTHROPIC creds + network.
Run: uv run python scripts/smoke_planner.py
Not part of the pytest suite (no network in CI)."""
import asyncio, sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node
import workspace_runtime.planner_node  # registers "Planner"

async def _echo(ctx):
    # Stand-in tool so the plan runs without real web tools (Plan 4 adds those).
    return {"echoed": ctx.inputs}

async def main():
    for t in ("web_search", "fetch", "extract", "synthesize", "Tool"):
        register_node(t, _echo)
    ws = Workspace(); loop = EventLoop(ws)
    loop.goal = "List three well-known sorting algorithms and one fact about each."
    loop.max_events = 2000
    await loop.run_until_idle()
    for nid, rec in ws.nodes.items():
        print(f"{nid:4} {rec.node_type:14} {rec.status.value:9} {rec.result}")

if __name__ == "__main__":
    asyncio.run(main())
