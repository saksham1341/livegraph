from __future__ import annotations
import json
import pathlib
from starlette.applications import Starlette
from starlette.responses import StreamingResponse, HTMLResponse, JSONResponse
from starlette.routing import Route
from workspace_runtime.dashboard.hub import DashboardHub
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop


async def run_goal(goal: str, hub: DashboardHub, subscribers=()):
    """Framework glue: run one goal on a FRESH workspace/loop, streaming to the hub.
    Returns the finished Workspace so the caller can read results."""
    ws = Workspace()
    loop = EventLoop(ws)
    loop.subscribe(hub.publish)
    for s in subscribers:
        loop.subscribe(s)
    loop.goal = goal
    await loop.run_until_idle()
    return ws




async def event_stream(hub: DashboardHub):
    q = hub.subscribe()
    try:
        while True:
            wire = await q.get()
            yield f"data: {json.dumps(wire)}\n\n"
    finally:
        hub.unsubscribe(q)


def make_app(hub: DashboardHub, on_invoke=None) -> Starlette:
    """Serve the live dashboard. If `on_invoke(goal)` is provided, the page's goal box
    POSTs to /invoke and the framework starts a run; without it the dashboard is
    read-only."""
    async def events(request):
        return StreamingResponse(event_stream(hub), media_type="text/event-stream")

    async def index(request):
        html = (pathlib.Path(__file__).with_name("index.html")).read_text()
        return HTMLResponse(html)

    async def invoke(request):
        if on_invoke is None:
            return JSONResponse({"error": "read-only dashboard"}, status_code=405)
        data = await request.json()
        goal = (data or {}).get("goal", "").strip()
        if not goal:
            return JSONResponse({"error": "missing goal"}, status_code=400)
        await on_invoke(goal)
        return JSONResponse({"ok": True})

    return Starlette(routes=[
        Route("/", index),
        Route("/events", events),
        Route("/invoke", invoke, methods=["POST"]),
    ])
