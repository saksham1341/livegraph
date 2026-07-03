# Live Dashboard (Plan 3) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax.

**Goal:** A read-only browser dashboard that renders the workspace live — nodes lighting up as they run, the cone striking through on a failure, a fresh graph blooming on repair — by streaming the runtime's event log over SSE to a static page that folds the same events. Also emit `GRAPH_COMPLETE` (the standing Plan-3 prerequisite).

**Architecture:** The dashboard is just another `*` subscriber on the event bus (Narrator-class). A `DashboardHub` fans each event to per-connection asyncio queues and keeps a replay buffer so a late-joining browser gets the full history then live tail. A Starlette app exposes `GET /events` (SSE, `text/event-stream`) and `GET /` (a self-contained static HTML page, no build step). The runtime, the hub, and uvicorn all run in one asyncio loop, so `loop.subscribe(hub.publish)` pushes synchronously with no locks. The browser folds the wire events into a graph model and re-renders. Determinism is untouched — the dashboard only observes.

**Tech Stack:** Python 3.11+, asyncio, the Plan-1/Plan-2 runtime (`workspace_runtime/*`), `starlette` + `uvicorn` (SSE server), vanilla JS + inline SVG for the page (no npm, no CDN). `pytest` + `pytest-asyncio`.

## Global Constraints

- The dashboard is READ-ONLY and observation-only: it must not change runtime behavior, emit intent, or alter `apply()`/replay. It subscribes via the existing `loop.subscribe(fn)` hook.
- One asyncio loop: the runtime task, the hub, and uvicorn share it. `hub.publish(event)` is sync (called from the loop's `notify`) and uses `queue.put_nowait`.
- The browser page is a single self-contained file (inline CSS + JS, inline SVG) — no external requests (works offline), no build step.
- `Write`/`Edit` tools are blocked by the worktree guard — write files via `Bash` heredocs. Run tests with `uv run pytest`.
- Commit only the files each task lists.
- Wire format is a SIMPLIFIED per-event dict produced by `to_wire(event)` (not raw `event_to_dict`) — decouples the UI from internal dataclasses and avoids enum-serialization surprises.

---

### Task 1: Emit `GRAPH_COMPLETE` when a graph's nodes are all terminal

**Files:**
- Modify: `workspace_runtime/loop.py`
- Test: `tests/test_graph_complete.py`

**Interfaces:**
- `EventLoop` gains `self._graph_completed: set` in `__init__`. A new method `_maybe_graph_complete(graph_id)` emits `GraphComplete(graph_id)` exactly once, when every node in that graph is terminal (COMPLETE/FAILED/CANCELLED). It is called from the `NodeComplete`, `NodeFailed`, and `NodeCancelled` reactions.

- [ ] **Step 1: Write the failing test** — create `tests/test_graph_complete.py`:
```python
from workspace_runtime.events import (
    Status, GraphCreated, AddNode, GraphComplete,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop

async def test_graph_complete_emitted_once_when_all_nodes_terminal():
    ws = Workspace(); loop = EventLoop(ws)
    seen = []
    loop.subscribe(lambda e: seen.append(e.graph_id)
                   if isinstance(e, GraphComplete) else None)
    loop.submit(GraphCreated("g0", "p1"))
    loop.submit(AddNode("a", None, "Tool", {"v": 1}, [], "g0", "p1"))
    loop.submit(AddNode("b", None, "Tool", {"v": 2}, ["a"], "g0", "p1"))
    await loop.run_until_idle()
    assert seen == ["g0"]          # emitted exactly once, after both nodes complete
    assert all(n.status == Status.COMPLETE for n in ws.nodes.values())
```

- [ ] **Step 2: Run to verify it fails** — `uv run pytest tests/test_graph_complete.py -v` → FAIL (no GraphComplete emitted).

- [ ] **Step 3: Implement** — in `workspace_runtime/loop.py`: add `self._graph_completed = set()` in `__init__` (next to the other fields). Ensure `GraphComplete` is imported from `workspace_runtime.events`. Add the helper and call it from the three terminal reactions. In `react`, the `NodeComplete` branch already exists — append the call; add the call in the `NodeFailed` branch; and add a `NodeCancelled` case (react currently has none):
```python
            case NodeComplete():
                for consumer in self.ws.rev_deps.get(event.node_id, set()):
                    self._maybe_dispatch(consumer)
                rec = self.ws.nodes.get(event.node_id)
                if rec and rec.node_type == "ExpansionPoint":
                    self.submit(NeedPlanner("EXPANSION",
                                {"graph": None, "watched": list(rec.deps)}))
                self._maybe_graph_complete(self.ws.graph_of(event.node_id))
                self._drain_pending()
            case NodeFailed():
                self._maybe_graph_complete(self.ws.graph_of(event.node_id))
                self._handle_failure(event.node_id)
                self._drain_pending()
            case NodeCancelled():
                self._maybe_graph_complete(self.ws.graph_of(event.node_id))
```
(The `NodeComplete`/`NodeFailed` branches otherwise keep their existing bodies — only the `_maybe_graph_complete(...)` line is added, plus the new `NodeCancelled` case. Preserve the rest of each branch exactly. Note: `NodeFailed` already had `_handle_failure` + `_drain_pending` from Plan 2 — keep them; just add the graph-complete line before them.)
```python
    def _maybe_graph_complete(self, graph_id) -> None:
        if graph_id in self._graph_completed:
            return
        members = self.ws.graphs.get(graph_id, set())
        if not members:
            return
        terminal = {Status.COMPLETE, Status.FAILED, Status.CANCELLED}
        if all(self.ws.nodes[n].status in terminal for n in members):
            self._graph_completed.add(graph_id)
            self.submit(GraphComplete(graph_id))
```

- [ ] **Step 4: Run tests** — `uv run pytest tests/test_graph_complete.py -v` → PASS. Then `uv run pytest -q` → FULL suite green (existing tests unaffected: `GraphComplete.apply` is a no-op, so state/replay signatures are unchanged; no existing test asserts exact log length).

- [ ] **Step 5: Commit**
```bash
git add workspace_runtime/loop.py tests/test_graph_complete.py
git commit -m "feat: emit GRAPH_COMPLETE when all nodes in a graph reach terminal"
```

---

### Task 2: DashboardHub — pub/sub with replay buffer + wire format

**Files:**
- Create: `workspace_runtime/dashboard/__init__.py` (empty)
- Create: `workspace_runtime/dashboard/hub.py`
- Test: `tests/test_dashboard_hub.py`

**Interfaces:**
- `to_wire(event) -> dict | None` — a browser-friendly dict per event; returns `None` for events the UI ignores. Fields: `GraphCreated→{kind,graph_id,owner}`, `AddNode→{kind,node_id,graph_id,node_type,parent,deps,label}` (label = `inputs.get("label")` or None), `UpdateNode→{kind,node_id,status}` (status normalized to a plain string; only when `fields` carries `status`, else None), `NodeComplete→{kind,node_id,status:"COMPLETE"}`, `NodeFailed→{kind,node_id,status:"FAILED",error}`, `NodeCancelled→{kind,node_id,status:"CANCELLED"}`, `GraphComplete→{kind,graph_id}`, `NeedPlanner→{kind,reason}`.
- `DashboardHub`: `publish(event)` — appends `to_wire(event)` (if not None) to the replay buffer and `put_nowait`s it on every subscriber queue. `subscribe() -> asyncio.Queue` — creates a queue, pre-loads it with the current replay buffer (so a late joiner replays history), registers it, returns it. `unsubscribe(q)` — drops it.

- [ ] **Step 1: Write the failing test** — create `tests/test_dashboard_hub.py`:
```python
import asyncio
from workspace_runtime.events import GraphCreated, AddNode, UpdateNode, Status, NodeComplete
from workspace_runtime.dashboard.hub import DashboardHub, to_wire

def test_to_wire_shapes():
    assert to_wire(GraphCreated("g1", "p1")) == {"kind": "GraphCreated", "graph_id": "g1", "owner": "p1"}
    an = to_wire(AddNode("n1", None, "Tool", {"label": "searchA"}, ["n0"], "g1", "p1"))
    assert an == {"kind": "AddNode", "node_id": "n1", "graph_id": "g1",
                  "node_type": "Tool", "parent": None, "deps": ["n0"], "label": "searchA"}
    assert to_wire(UpdateNode("n1", {"status": Status.RUNNING})) == {
        "kind": "UpdateNode", "node_id": "n1", "status": "RUNNING"}
    assert to_wire(NodeComplete("n1", {"x": 1})) == {
        "kind": "NodeComplete", "node_id": "n1", "status": "COMPLETE"}

async def test_late_subscriber_replays_then_tails():
    hub = DashboardHub()
    hub.publish(GraphCreated("g1", "p1"))
    hub.publish(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    q = hub.subscribe()                       # subscribes AFTER two events
    assert q.qsize() == 2                      # replayed both
    first = q.get_nowait(); second = q.get_nowait()
    assert first["kind"] == "GraphCreated" and second["kind"] == "AddNode"
    hub.publish(NodeComplete("n1", None))      # live
    live = q.get_nowait()
    assert live == {"kind": "NodeComplete", "node_id": "n1", "status": "COMPLETE"}

def test_status_only_updatenode_is_dropped():
    # an UpdateNode with no status change carries nothing the UI needs
    assert to_wire(UpdateNode("n1", {"inputs": {"x": 1}})) is None
```

- [ ] **Step 2: Run to verify it fails** — `uv run pytest tests/test_dashboard_hub.py -v` → FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement** — create `workspace_runtime/dashboard/__init__.py` (empty), then `workspace_runtime/dashboard/hub.py`:
```python
from __future__ import annotations
import asyncio

def to_wire(e):
    t = type(e).__name__
    if t == "GraphCreated":
        return {"kind": t, "graph_id": e.graph_id, "owner": e.owner}
    if t == "AddNode":
        label = e.inputs.get("label") if isinstance(e.inputs, dict) else None
        return {"kind": t, "node_id": e.node_id, "graph_id": e.graph_id,
                "node_type": e.node_type, "parent": e.parent,
                "deps": list(e.deps), "label": label}
    if t == "UpdateNode":
        st = e.fields.get("status") if isinstance(e.fields, dict) else None
        if st is None:
            return None
        return {"kind": t, "node_id": e.node_id,
                "status": getattr(st, "value", st)}
    if t == "NodeComplete":
        return {"kind": t, "node_id": e.node_id, "status": "COMPLETE"}
    if t == "NodeFailed":
        return {"kind": t, "node_id": e.node_id, "status": "FAILED", "error": e.error}
    if t == "NodeCancelled":
        return {"kind": t, "node_id": e.node_id, "status": "CANCELLED"}
    if t == "GraphComplete":
        return {"kind": t, "graph_id": e.graph_id}
    if t == "NeedPlanner":
        return {"kind": t, "reason": e.reason}
    return None

class DashboardHub:
    def __init__(self):
        self._buffer: list = []
        self._subs: list[asyncio.Queue] = []

    def publish(self, event) -> None:
        wire = to_wire(event)
        if wire is None:
            return
        self._buffer.append(wire)
        for q in self._subs:
            q.put_nowait(wire)

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue()
        for wire in self._buffer:
            q.put_nowait(wire)
        self._subs.append(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        if q in self._subs:
            self._subs.remove(q)
```

- [ ] **Step 4: Run tests** — `uv run pytest tests/test_dashboard_hub.py -v` → PASS (3). Full suite green.

- [ ] **Step 5: Commit**
```bash
git add workspace_runtime/dashboard/__init__.py workspace_runtime/dashboard/hub.py tests/test_dashboard_hub.py
git commit -m "feat: DashboardHub pub/sub with replay buffer + browser wire format"
```

---

### Task 3: SSE server — Starlette `/events` + `/`

**Files:**
- Create: `workspace_runtime/dashboard/server.py`
- Test: `tests/test_dashboard_server.py`

**Interfaces:**
- `async def event_stream(hub) -> AsyncIterator[str]` — subscribes to the hub and yields SSE frames `f"data: {json}\n\n"` for each wire event (replayed history first, then live); on cancellation, unsubscribes.
- `make_app(hub) -> Starlette` — routes: `GET /events` → `StreamingResponse(event_stream(hub), media_type="text/event-stream")`; `GET /` → `HTMLResponse(INDEX_HTML)` (INDEX_HTML is filled in Task 4; for this task a minimal placeholder page string is fine and Task 4 replaces it).

- [ ] **Step 1: Add deps** — run `uv add starlette uvicorn`. Confirm they land under `[project].dependencies`.

- [ ] **Step 2: Write the failing test** — create `tests/test_dashboard_server.py`:
```python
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
    assert json.loads(frame2[6:].strip()) == {"kind": "NodeComplete", "node_id": "n1", "status": "COMPLETE"}
    await gen.aclose()

def test_index_route_serves_html():
    from starlette.testclient import TestClient
    hub = DashboardHub()
    client = TestClient(make_app(hub))
    r = client.get("/")
    assert r.status_code == 200
    assert "text/html" in r.headers["content-type"]
    assert "<" in r.text                             # some HTML
```

- [ ] **Step 3: Run to verify it fails** — `uv run pytest tests/test_dashboard_server.py -v` → FAIL (`ModuleNotFoundError`).

- [ ] **Step 4: Implement** — create `workspace_runtime/dashboard/server.py`:
```python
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
```

- [ ] **Step 5: Run tests** — `uv run pytest tests/test_dashboard_server.py -v` → PASS (2). Full suite green.

- [ ] **Step 6: Commit**
```bash
git add pyproject.toml uv.lock workspace_runtime/dashboard/server.py tests/test_dashboard_server.py
git commit -m "feat: SSE dashboard server (Starlette /events stream + / page)"
```

---

### Task 4: Browser page + runnable entrypoint (manual acceptance)

**Files:**
- Modify: `workspace_runtime/dashboard/server.py` (replace `INDEX_HTML` with the real page)
- Create: `scripts/run_dashboard.py`
- Test: `tests/test_dashboard_page.py` (a light check that the served page contains the fold+render hooks)

**Interfaces:**
- `INDEX_HTML` becomes a self-contained page: connects `new EventSource("/events")`, folds wire events into a `graphs` model, and re-renders graphs (boxes) + nodes (status-colored pills) + a header showing the latest `NeedPlanner`. Statuses: PENDING grey, RUNNING blue, COMPLETE green, FAILED red, CANCELLED grey+strikethrough.
- `scripts/run_dashboard.py`: builds a `Workspace`+`EventLoop`, a `DashboardHub`, wires `loop.subscribe(hub.publish)`, registers demo tools, sets a planner (deterministic self-healing DEMO by default so it works with no API key; `--real` uses the Anthropic planner), starts uvicorn serving `make_app(hub)` on `127.0.0.1:8000`, waits briefly, runs the scenario, and keeps the server alive so the final tree stays visible.

- [ ] **Step 1: Write the failing test** — create `tests/test_dashboard_page.py`:
```python
from starlette.testclient import TestClient
from workspace_runtime.dashboard.hub import DashboardHub
from workspace_runtime.dashboard.server import make_app

def test_page_has_eventsource_and_render_hooks():
    client = TestClient(make_app(DashboardHub()))
    html = client.get("/").text
    assert "EventSource('/events')" in html or 'EventSource("/events")' in html
    assert "GraphCreated" in html and "NodeFailed" in html   # folds these
    assert "<svg" in html or "createElement" in html          # renders something
```

- [ ] **Step 2: Run to verify it fails** — `uv run pytest tests/test_dashboard_page.py -v` → FAIL (placeholder page lacks the hooks).

- [ ] **Step 3: Replace `INDEX_HTML`** in `workspace_runtime/dashboard/server.py` with the real page (keep the rest of server.py unchanged). Use this exact string:
```python
INDEX_HTML = """<!doctype html>
<meta charset="utf-8"><title>Workspace Runtime — live</title>
<style>
 body{margin:0;font:13px system-ui,sans-serif;background:#0f1117;color:#e6e6e6}
 header{padding:10px 14px;background:#171a23;border-bottom:1px solid #2a2f3a}
 #demand{color:#7aa2ff}
 #board{display:flex;flex-wrap:wrap;gap:14px;padding:14px}
 .graph{border:1px solid #2a2f3a;border-radius:8px;padding:8px 10px;min-width:150px;background:#141721}
 .graph h4{margin:0 0 6px;font-size:11px;color:#8b93a7;font-weight:600}
 .node{display:flex;align-items:center;gap:6px;margin:3px 0;padding:3px 7px;border-radius:6px;background:#1b1f2b}
 .dot{width:9px;height:9px;border-radius:50%;flex:0 0 auto}
 .PENDING .dot{background:#5b6270}.RUNNING .dot{background:#4a90ff;animation:p 1s infinite}
 .COMPLETE .dot{background:#3ecf7b}.FAILED .dot{background:#ff5c5c}
 .CANCELLED .dot{background:#5b6270}.CANCELLED .lbl{text-decoration:line-through;color:#7a808e}
 .FAILED .lbl{color:#ff9a9a}
 @keyframes p{50%{opacity:.35}}
 .type{color:#6b7280;font-size:11px}
</style>
<header>Workspace Runtime — <span id="demand">connecting…</span></header>
<div id="board"></div>
<script>
const graphs = {};           // gid -> {owner, nodes:{nid:{type,label,status,deps}}}
const board = document.getElementById('board');
const demand = document.getElementById('demand');
function render(){
  board.innerHTML = '';
  for(const gid of Object.keys(graphs)){
    const g = graphs[gid];
    const box = document.createElement('div'); box.className='graph';
    const h = document.createElement('h4'); h.textContent = gid+'  (owner '+g.owner+')'; box.appendChild(h);
    for(const nid of Object.keys(g.nodes)){
      const n = g.nodes[nid];
      const row = document.createElement('div'); row.className='node '+(n.status||'PENDING');
      const d = document.createElement('span'); d.className='dot'; row.appendChild(d);
      const lbl = document.createElement('span'); lbl.className='lbl'; lbl.textContent = (n.label||nid); row.appendChild(lbl);
      const ty = document.createElement('span'); ty.className='type'; ty.textContent = n.type; row.appendChild(ty);
      box.appendChild(row);
    }
    board.appendChild(box);
  }
}
function fold(ev){
  if(ev.kind==='GraphCreated'){ graphs[ev.graph_id] = {owner:ev.owner, nodes:{}}; }
  else if(ev.kind==='AddNode'){ (graphs[ev.graph_id]=graphs[ev.graph_id]||{owner:'?',nodes:{}}).nodes[ev.node_id]={type:ev.node_type,label:ev.label,status:'PENDING',deps:ev.deps}; }
  else if(ev.kind==='UpdateNode'||ev.kind==='NodeComplete'||ev.kind==='NodeFailed'||ev.kind==='NodeCancelled'){
    for(const gid in graphs){ const nd=graphs[gid].nodes[ev.node_id]; if(nd){ nd.status=ev.status; } }
  }
  else if(ev.kind==='NeedPlanner'){ demand.textContent = 'NEED_PLANNER '+ev.reason; }
  else if(ev.kind==='GraphComplete'){ /* could badge the graph as done */ }
}
const es = new EventSource('/events');
es.onopen = ()=>{ demand.textContent='live'; };
es.onmessage = (m)=>{ fold(JSON.parse(m.data)); render(); };
</script>
"""
```

- [ ] **Step 4: Write the entrypoint** — create `scripts/run_dashboard.py`:
```python
"""Live dashboard. Default: a deterministic self-healing DEMO (no API key needed).
`--real`: use the real Anthropic planner (needs credentials).
Run: uv run python scripts/run_dashboard.py      (then open http://127.0.0.1:8000)
     uv run python scripts/run_dashboard.py --real
"""
import asyncio, sys
import uvicorn
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem
import workspace_runtime.planner_node
from workspace_runtime.dashboard.hub import DashboardHub
from workspace_runtime.dashboard.server import make_app

async def _slow_echo(ctx):
    await asyncio.sleep(0.6)           # pace so the browser animates
    return ctx.inputs
async def _slow_fail(ctx):
    await asyncio.sleep(0.6)
    raise RuntimeError("source timed out")

def install_tools():
    for t in ("web_search", "fetch", "extract", "synthesize", "Tool"):
        register_node(t, _slow_echo)
    register_node("FailTool", _slow_fail)

def label_of(res):
    return res.get("label") if isinstance(res, dict) else None

def demo_planner_factory():
    async def demo_planner(goal, view):
        if view.get("reason") == "REPAIR":
            surv = view["survivors"]
            sb = next((r for r, res in surv.items() if label_of(res) == "searchB"), None)
            if sb is None:
                return PlanBatch(nodes=[])
            return PlanBatch(nodes=[
                WorkItem(id="fetchB2",   node_type="fetch",   inputs={"label": "fetchB (recovered)"}, deps=[sb]),
                WorkItem(id="extractB2", node_type="extract", inputs={"label": "extractB (recovered)"}, parent="fetchB2", deps=["fetchB2"]),
                WorkItem(id="synthB2",   node_type="synthesize", inputs={"label": "synthesis-B"}, deps=["extractB2"]),
            ])
        return PlanBatch(nodes=[
            WorkItem(id="searchA", node_type="web_search", inputs={"label": "searchA"}),
            WorkItem(id="fetchA",  node_type="fetch",      inputs={"label": "fetchA"},  parent="searchA", deps=["searchA"]),
            WorkItem(id="extractA",node_type="extract",    inputs={"label": "extractA"},parent="fetchA",  deps=["fetchA"]),
            WorkItem(id="synthA",  node_type="synthesize", inputs={"label": "synthesis-A"}, deps=["extractA"]),
            WorkItem(id="searchB", node_type="web_search", inputs={"label": "searchB"}),
            WorkItem(id="fetchB",  node_type="FailTool",   inputs={"label": "fetchB"},  parent="searchB", deps=["searchB"]),
            WorkItem(id="extractB",node_type="extract",    inputs={"label": "extractB"},parent="fetchB",  deps=["fetchB"]),
            WorkItem(id="synthB",  node_type="synthesize", inputs={"label": "synthesis-B"}, deps=["extractB"]),
        ])
    return demo_planner

async def main():
    real = "--real" in sys.argv
    hub = DashboardHub()
    ws = Workspace(); loop = EventLoop(ws); loop.max_events = 3000
    loop.subscribe(hub.publish)
    install_tools()
    if real:
        loop.goal = "List three sorting algorithms and one fact about each."
        planning.set_planner(planning.anthropic_planner)   # needs creds
    else:
        loop.goal = "Two parallel research lines with one failing source."
        planning.set_planner(demo_planner_factory())
    config = uvicorn.Config(make_app(hub), host="127.0.0.1", port=8000, log_level="warning")
    server = uvicorn.Server(config)
    server_task = asyncio.create_task(server.serve())
    await asyncio.sleep(1.0)
    print("\n  Dashboard live at http://127.0.0.1:8000  — open it now.")
    print("  Starting the run in 4s (open the page first to watch it build live)…\n")
    await asyncio.sleep(4.0)
    await loop.run_until_idle()
    print("  Run complete. Dashboard still serving the final state — Ctrl-C to exit.")
    await server_task

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
```

- [ ] **Step 5: Run tests** — `uv run pytest tests/test_dashboard_page.py -v` → PASS. Full suite `uv run pytest -q` → green. Do NOT run `scripts/run_dashboard.py` in CI (it starts a server + sleeps). Manual acceptance (the reviewer/controller does this): `uv run python scripts/run_dashboard.py`, open http://127.0.0.1:8000, confirm the tree builds, `fetchB` turns red, its cone strikes through, and a fresh recovered branch turns green.

- [ ] **Step 6: Commit**
```bash
git add workspace_runtime/dashboard/server.py scripts/run_dashboard.py tests/test_dashboard_page.py
git commit -m "feat: live browser dashboard page + runnable entrypoint (demo + --real)"
```

---

## Coverage
- Acceptance test 8 (dashboard liveness) — Task 4 manual acceptance.
- KNOWN_GAPS Plan-3 prerequisite (`GRAPH_COMPLETE` emission) — Task 1.
- The dashboard is a pure `loop.subscribe` observer; determinism/replay untouched.
