from starlette.testclient import TestClient
from workspace_runtime.dashboard.hub import DashboardHub
from workspace_runtime.dashboard.server import make_app

def test_page_has_eventsource_and_render_hooks():
    client = TestClient(make_app(DashboardHub()))
    html = client.get("/").text
    assert "EventSource('/events')" in html or 'EventSource("/events")' in html
    assert "GraphCreated" in html and "NodeFailed" in html   # folds these
    assert "<svg" in html or "createElement" in html          # renders something
