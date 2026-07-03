from __future__ import annotations
import json
from starlette.applications import Starlette
from starlette.responses import StreamingResponse, HTMLResponse
from starlette.routing import Route
from workspace_runtime.dashboard.hub import DashboardHub

INDEX_HTML = "<!doctype html><title>Workspace Runtime</title><p>dashboard</p>"  # replaced in Task 4

async def event_stream(hub: DashboardHub):
    q = hub.subscribe()
    try:
        while True:
            wire = await q.get()
            yield f"data: {json.dumps(wire)}\n\n"
    finally:
        hub.unsubscribe(q)

def make_app(hub: DashboardHub) -> Starlette:
    async def events(request):
        return StreamingResponse(event_stream(hub), media_type="text/event-stream")
    async def index(request):
        return HTMLResponse(INDEX_HTML)
    return Starlette(routes=[Route("/", index), Route("/events", events)])
