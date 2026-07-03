import asyncio
import json
from workspace_runtime.events import GraphCreated, NodeComplete
from workspace_runtime.dashboard.hub import DashboardHub
from workspace_runtime.dashboard.server import event_stream, make_app

async def test_event_stream_yields_sse_frames_replay_then_live():
    hub = DashboardHub()
    hub.publish(GraphCreated("g1", "p1"))          # buffered before the stream opens
    gen = event_stream(hub)
    frame1 = await gen.__anext__()                  # replayed
    assert frame1.startswith("data: ") and frame1.endswith("\n\n")
    assert json.loads(frame1[6:].strip()) == {"kind": "GraphCreated", "graph_id": "g1", "owner": "p1"}
    hub.publish(NodeComplete("n1", None))           # live
    frame2 = await gen.__anext__()
    assert json.loads(frame2[6:].strip()) == {"kind": "NodeComplete", "node_id": "n1", "status": "COMPLETE", "result": None}
    await gen.aclose()

def test_index_route_serves_html():
    from starlette.testclient import TestClient
    hub = DashboardHub()
    client = TestClient(make_app(hub))
    r = client.get("/")
    assert r.status_code == 200
    assert "text/html" in r.headers["content-type"]
    assert "<" in r.text
