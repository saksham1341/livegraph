from starlette.testclient import TestClient
from workspace_runtime.dashboard.hub import DashboardHub
from workspace_runtime.dashboard.server import make_app

def test_page_has_eventsource_and_render_hooks():
    client = TestClient(make_app(DashboardHub()))
    html = client.get("/").text
    assert "EventSource('/events')" in html or 'EventSource("/events")' in html
    assert "AddNode" in html and "NodeFailed" in html and "Reset" in html  # folds these
    assert "/invoke" in html                                   # goal invocation wired
    assert "<svg" in html or "createElement" in html          # renders something
    assert "report-btn" in html and "function md(" in html   # report view
