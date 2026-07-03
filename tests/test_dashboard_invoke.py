"""The dashboard is goal-driven: hub.reset() blanks the view, and POST /invoke starts
a run via the injected on_invoke callback."""
from starlette.testclient import TestClient
from workspace_runtime.dashboard.hub import DashboardHub
from workspace_runtime.dashboard.server import make_app


def test_reset_clears_buffer_and_signals_subscribers():
    hub = DashboardHub()
    hub.publish_wire = None  # noqa: placeholder to keep name explicit
    q = hub.subscribe()
    hub._buffer.append({"kind": "AddNode", "node_id": "n1"})   # simulate prior run
    hub.reset()
    # a fresh subscriber replays only the reset baseline, not the old graph
    q2 = hub.subscribe()
    replay = []
    while not q2.empty():
        replay.append(q2.get_nowait())
    assert replay == [{"kind": "Reset"}]


def test_invoke_route_calls_on_invoke():
    hub = DashboardHub()
    seen = {}
    async def on_invoke(goal):
        seen["goal"] = goal
    client = TestClient(make_app(hub, on_invoke))
    r = client.post("/invoke", json={"goal": "map the coastline"})
    assert r.status_code == 200 and r.json() == {"ok": True}
    assert seen["goal"] == "map the coastline"


def test_invoke_requires_a_goal():
    hub = DashboardHub()
    async def on_invoke(goal):
        pass
    client = TestClient(make_app(hub, on_invoke))
    assert client.post("/invoke", json={"goal": "  "}).status_code == 400


def test_read_only_dashboard_rejects_invoke():
    client = TestClient(make_app(DashboardHub()))          # no on_invoke
    assert client.post("/invoke", json={"goal": "x"}).status_code == 405
