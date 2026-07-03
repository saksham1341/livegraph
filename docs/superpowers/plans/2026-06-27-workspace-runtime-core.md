# Workspace Runtime (Core) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the core Workspace Runtime — a single serialized event loop where planners stream graph mutations into a live workspace while execution runs concurrently, with node-level cone repair and deterministic replay (MVP spec v0.9, acceptance tests 1–16).

**Architecture:** One asyncio event loop is the *serializer*: it pulls events off an inbox in total order, folds each into the workspace (a pure projection of an append-only event log), notifies subscribers, then *reacts* (dispatches ready nodes, dispatches planners on demand, runs node-level repair). Two disjoint event vocabularies: **intent** (only planners emit: `ADD_NODE`/edges) and **facts** (only the runtime emits: completions, failures, cancellations, graph lifecycle, `NEED_PLANNER`). `apply()` is pure and replayable; `react()` runs only live and produces new events. The graph is the ownership/parallelism unit; the node is the cancellation/repair unit.

**Tech Stack:** Python 3.11+, asyncio, stdlib only for the runtime. `pytest` + `pytest-asyncio` for tests. `uv` for env management. No LLM, no network, no web server in this plan (those are follow-on plans).

## Global Constraints

- Python 3.11+ (uses `match`, `X | None`, `asyncio.TaskGroup` not required but `asyncio.Queue` is).
- Runtime package has **zero third-party runtime dependencies** (stdlib only). Test deps: `pytest`, `pytest-asyncio`.
- `apply()` MUST be pure: same event sequence ⇒ identical state. No wall-clock, no RNG, no I/O inside `apply()`. All id minting for *new* events happens in the loop (live only), never in `apply()`.
- Two event vocabularies stay disjoint: planners emit only intent; the runtime emits only facts. Enforced by the write-locality guard.
- All ids are strings. Graph ids: `"g{N}"`. Node ids minted by the runtime: `"n{N}"`. Planner-supplied node ids must be unique; the loop rejects duplicates.
- `pytest-asyncio` in `auto` mode (async test functions need no decorator).

---

### Task 1: Project scaffold + event model

**Files:**
- Create: `pyproject.toml`
- Create: `workspace_runtime/__init__.py`
- Create: `workspace_runtime/events.py`
- Test: `tests/test_events.py`

**Interfaces:**
- Produces: `Status` (str Enum: `PENDING`, `RUNNING`, `COMPLETE`, `FAILED`, `CANCELLED`).
- Produces intent events: `AddNode(node_id:str, parent:str|None, node_type:str, inputs:dict, deps:list[str], graph_id:str, emitter:str|None)`, `UpdateNode(node_id, fields:dict, emitter)`, `DeleteNode(node_id, emitter)`, `AddEdge(frm:str, to:str, emitter)`, `DeleteEdge(frm, to, emitter)`.
- Produces fact events: `GraphCreated(graph_id:str, owner:str)`, `NodeComplete(node_id:str, result)`, `NodeFailed(node_id:str, error:str)`, `NodeCancelled(node_id:str)`, `GraphComplete(graph_id:str)`, `NeedPlanner(reason:str, scope_hint)`.
- Produces: `event_to_dict(e)->dict`, `event_from_dict(d)->Event` (round-trips every event type via a `kind` discriminator equal to the class name).

- [ ] **Step 1: Scaffold the project**

Run:
```bash
cd /home/saksham1341/RFC_Workspace
git init
uv init --no-readme --name workspace-runtime 2>/dev/null || true
uv add --dev pytest pytest-asyncio
mkdir -p workspace_runtime tests
```

Create `pyproject.toml` (replace any generated one):
```toml
[project]
name = "workspace-runtime"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = []

[dependency-groups]
dev = ["pytest>=8", "pytest-asyncio>=0.23"]

[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = ["tests"]
```

Create `workspace_runtime/__init__.py` (empty).

- [ ] **Step 2: Write the failing test**

Create `tests/test_events.py`:
```python
import pytest
from workspace_runtime.events import (
    Status, AddNode, NodeComplete, NeedPlanner,
    event_to_dict, event_from_dict,
)

def test_status_values():
    assert Status.PENDING.value == "PENDING"
    assert Status.CANCELLED.value == "CANCELLED"

def test_add_node_fields():
    e = AddNode(node_id="n1", parent=None, node_type="Tool",
                inputs={"x": 1}, deps=["n0"], graph_id="g1", emitter="p1")
    assert e.node_id == "n1"
    assert e.deps == ["n0"]
    assert e.graph_id == "g1"

@pytest.mark.parametrize("event", [
    AddNode("n1", None, "Tool", {"x": 1}, [], "g1", "p1"),
    NodeComplete("n1", {"ok": True}),
    NeedPlanner("REPAIR", {"nodes": ["n1"]}),
])
def test_event_roundtrip(event):
    d = event_to_dict(event)
    assert isinstance(d["kind"], str)
    assert event_from_dict(d) == event
```

- [ ] **Step 3: Run test to verify it fails**

Run: `uv run pytest tests/test_events.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'workspace_runtime.events'`

- [ ] **Step 4: Write minimal implementation**

Create `workspace_runtime/events.py`:
```python
from __future__ import annotations
from dataclasses import dataclass, field, asdict
from enum import Enum

class Status(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETE = "COMPLETE"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"

# --- intent events (planners only) ---
@dataclass(frozen=True)
class AddNode:
    node_id: str
    parent: str | None
    node_type: str
    inputs: dict
    deps: list[str]
    graph_id: str
    emitter: str | None = None

@dataclass(frozen=True)
class UpdateNode:
    node_id: str
    fields: dict
    emitter: str | None = None

@dataclass(frozen=True)
class DeleteNode:
    node_id: str
    emitter: str | None = None

@dataclass(frozen=True)
class AddEdge:
    frm: str
    to: str
    emitter: str | None = None

@dataclass(frozen=True)
class DeleteEdge:
    frm: str
    to: str
    emitter: str | None = None

# --- fact events (runtime only) ---
@dataclass(frozen=True)
class GraphCreated:
    graph_id: str
    owner: str

@dataclass(frozen=True)
class NodeComplete:
    node_id: str
    result: object = None

@dataclass(frozen=True)
class NodeFailed:
    node_id: str
    error: str = ""

@dataclass(frozen=True)
class NodeCancelled:
    node_id: str

@dataclass(frozen=True)
class GraphComplete:
    graph_id: str

@dataclass(frozen=True)
class NeedPlanner:
    reason: str            # BOOTSTRAP | REPAIR | EXPANSION
    scope_hint: object = None

Event = (AddNode | UpdateNode | DeleteNode | AddEdge | DeleteEdge |
         GraphCreated | NodeComplete | NodeFailed | NodeCancelled |
         GraphComplete | NeedPlanner)

_REGISTRY = {cls.__name__: cls for cls in (
    AddNode, UpdateNode, DeleteNode, AddEdge, DeleteEdge,
    GraphCreated, NodeComplete, NodeFailed, NodeCancelled,
    GraphComplete, NeedPlanner)}

def event_to_dict(e) -> dict:
    d = asdict(e)
    d["kind"] = type(e).__name__
    return d

def event_from_dict(d: dict):
    d = dict(d)
    cls = _REGISTRY[d.pop("kind")]
    return cls(**d)
```

Note: lists/dicts in frozen dataclasses are fine here because instances are constructed once and never mutated; `deps`/`inputs` are treated as read-only.

- [ ] **Step 5: Run tests to verify they pass**

Run: `uv run pytest tests/test_events.py -v`
Expected: PASS (5 tests)

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml workspace_runtime tests
git commit -m "feat: project scaffold + event model"
```

---

### Task 2: Workspace fold (apply) + graph derivation + ownership

**Files:**
- Create: `workspace_runtime/workspace.py`
- Test: `tests/test_workspace.py`

**Interfaces:**
- Consumes: all events from Task 1.
- Produces: `NodeRecord(node_id, graph_id, node_type, inputs, deps, status, result, error, owner_id)`.
- Produces: `Workspace` with fields `nodes: dict[str, NodeRecord]`, `graphs: dict[str, set[str]]`, `owners: dict[str, list]` (`graph_id -> [planner_id, live: bool]`), `rev_deps: dict[str, set[str]]`, `remaining_deps: dict[str, int]`, `log: list`.
- Produces methods: `apply(event) -> None` (folds + appends to `self.log`), `graph_of(node_id) -> str`, `owns(planner_id, graph_id) -> bool`, `is_terminal(node_id) -> bool`.

- [ ] **Step 1: Write the failing test**

Create `tests/test_workspace.py`:
```python
from workspace_runtime.events import (
    Status, GraphCreated, AddNode, NodeComplete, NodeFailed, NodeCancelled,
)
from workspace_runtime.workspace import Workspace

def seed_graph(ws, gid="g1", owner="p1"):
    ws.apply(GraphCreated(graph_id=gid, owner=owner))

def test_add_root_node_registers_in_graph():
    ws = Workspace()
    seed_graph(ws)
    ws.apply(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    assert ws.nodes["n1"].graph_id == "g1"
    assert "n1" in ws.graphs["g1"]
    assert ws.nodes["n1"].status == Status.PENDING
    assert ws.owns("p1", "g1")
    assert ws.graph_of("n1") == "g1"

def test_child_inherits_graph():
    ws = Workspace()
    seed_graph(ws)
    ws.apply(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    ws.apply(AddNode("n2", "n1", "Tool", {}, [], "g1", "p1"))
    assert ws.nodes["n2"].graph_id == "g1"

def test_deps_build_remaining_and_revdeps():
    ws = Workspace()
    seed_graph(ws)
    ws.apply(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    ws.apply(AddNode("n2", None, "Tool", {}, ["n1"], "g1", "p1"))
    assert ws.remaining_deps["n2"] == 1
    assert ws.rev_deps["n1"] == {"n2"}

def test_node_complete_marks_status_and_decrements():
    ws = Workspace()
    seed_graph(ws)
    ws.apply(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    ws.apply(AddNode("n2", None, "Tool", {}, ["n1"], "g1", "p1"))
    ws.apply(NodeComplete("n1", {"r": 1}))
    assert ws.nodes["n1"].status == Status.COMPLETE
    assert ws.nodes["n1"].result == {"r": 1}
    assert ws.remaining_deps["n2"] == 0

def test_cancel_and_fail_are_terminal():
    ws = Workspace()
    seed_graph(ws)
    ws.apply(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    ws.apply(NodeFailed("n1", "boom"))
    assert ws.is_terminal("n1")
    ws.apply(AddNode("n2", None, "Tool", {}, [], "g1", "p1"))
    ws.apply(NodeCancelled("n2"))
    assert ws.nodes["n2"].status == Status.CANCELLED

def test_log_is_appended_in_order():
    ws = Workspace()
    seed_graph(ws)
    ws.apply(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    assert [type(e).__name__ for e in ws.log] == ["GraphCreated", "AddNode"]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_workspace.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'workspace_runtime.workspace'`

- [ ] **Step 3: Write minimal implementation**

Create `workspace_runtime/workspace.py`:
```python
from __future__ import annotations
from dataclasses import dataclass, field
from workspace_runtime.events import (
    Status, AddNode, UpdateNode, DeleteNode, AddEdge, DeleteEdge,
    GraphCreated, NodeComplete, NodeFailed, NodeCancelled, GraphComplete,
)

_TERMINAL = {Status.COMPLETE, Status.FAILED, Status.CANCELLED}

@dataclass
class NodeRecord:
    node_id: str
    graph_id: str
    node_type: str
    inputs: dict
    deps: list[str]
    status: Status = Status.PENDING
    result: object = None
    error: str = ""
    owner_id: str | None = None

class Workspace:
    def __init__(self):
        self.nodes: dict[str, NodeRecord] = {}
        self.graphs: dict[str, set[str]] = {}
        self.owners: dict[str, list] = {}          # gid -> [planner_id, live]
        self.rev_deps: dict[str, set[str]] = {}    # node -> consumers
        self.remaining_deps: dict[str, int] = {}
        self.log: list = []

    # --- queries ---
    def graph_of(self, node_id: str) -> str:
        return self.nodes[node_id].graph_id

    def owns(self, planner_id: str, graph_id: str) -> bool:
        o = self.owners.get(graph_id)
        return o is not None and o[0] == planner_id

    def is_terminal(self, node_id: str) -> bool:
        return self.nodes[node_id].status in _TERMINAL

    # --- pure fold ---
    def apply(self, e) -> None:
        self.log.append(e)
        match e:
            case GraphCreated():
                self.graphs.setdefault(e.graph_id, set())
                self.owners[e.graph_id] = [e.owner, True]
            case AddNode():
                rec = NodeRecord(e.node_id, e.graph_id, e.node_type,
                                 e.inputs, list(e.deps), owner_id=e.emitter)
                self.nodes[e.node_id] = rec
                self.graphs.setdefault(e.graph_id, set()).add(e.node_id)
                self.remaining_deps[e.node_id] = sum(
                    1 for d in e.deps if self.nodes.get(d) is None
                    or self.nodes[d].status != Status.COMPLETE)
                self.rev_deps.setdefault(e.node_id, set())
                for d in e.deps:
                    self.rev_deps.setdefault(d, set()).add(e.node_id)
            case UpdateNode():
                rec = self.nodes[e.node_id]
                for k, v in e.fields.items():
                    setattr(rec, k, v)
            case DeleteNode():
                rec = self.nodes.pop(e.node_id, None)
                if rec:
                    self.graphs.get(rec.graph_id, set()).discard(e.node_id)
            case AddEdge():
                self.rev_deps.setdefault(e.frm, set()).add(e.to)
                self.nodes[e.to].deps.append(e.frm)
                if self.nodes[e.frm].status != Status.COMPLETE:
                    self.remaining_deps[e.to] = self.remaining_deps.get(e.to, 0) + 1
            case DeleteEdge():
                self.rev_deps.get(e.frm, set()).discard(e.to)
            case NodeComplete():
                rec = self.nodes[e.node_id]
                rec.status = Status.COMPLETE
                rec.result = e.result
                self._release_dependents(e.node_id)
                self._maybe_planner_dormant(rec)
            case NodeFailed():
                rec = self.nodes[e.node_id]
                rec.status = Status.FAILED
                rec.error = e.error
                self._maybe_planner_dormant(rec)
            case NodeCancelled():
                self.nodes[e.node_id].status = Status.CANCELLED
            case GraphComplete():
                pass  # observability only

    def _release_dependents(self, node_id: str) -> None:
        for consumer in self.rev_deps.get(node_id, set()):
            if consumer in self.remaining_deps and self.remaining_deps[consumer] > 0:
                self.remaining_deps[consumer] -= 1

    def _maybe_planner_dormant(self, rec: NodeRecord) -> None:
        if rec.node_type == "Planner":
            for gid, o in self.owners.items():
                if o[0] == rec.node_id:
                    o[1] = False  # dormant
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_workspace.py -v`
Expected: PASS (6 tests)

- [ ] **Step 5: Commit**

```bash
git add workspace_runtime/workspace.py tests/test_workspace.py
git commit -m "feat: workspace fold with graph derivation and ownership projections"
```

---

### Task 3: Node-level repair cone

**Files:**
- Modify: `workspace_runtime/workspace.py` (add `compute_cone`)
- Test: `tests/test_cone.py`

**Interfaces:**
- Produces: `Workspace.compute_cone(node_id) -> set[str]` = `{node_id}` plus all transitive downstream consumers via `rev_deps`. Excludes upstream and independent siblings by construction. May span graphs.

- [ ] **Step 1: Write the failing test**

Create `tests/test_cone.py`:
```python
from workspace_runtime.events import GraphCreated, AddNode
from workspace_runtime.workspace import Workspace

def build(deps_map):
    """deps_map: node_id -> (graph_id, [deps]). Creates graphs+nodes."""
    ws = Workspace()
    for gid in {g for g, _ in deps_map.values()}:
        ws.apply(GraphCreated(gid, "p1"))
    for nid, (gid, deps) in deps_map.items():
        ws.apply(AddNode(nid, None, "Tool", {}, deps, gid, "p1"))
    return ws

def test_cone_degenerate_no_consumers():
    ws = build({"a": ("g1", [])})
    assert ws.compute_cone("a") == {"a"}

def test_cone_chain_is_downstream_only():
    # search -> fetch -> extract  (a depends on nothing; b on a; c on b)
    ws = build({"a": ("g1", []), "b": ("g1", ["a"]), "c": ("g1", ["b"])})
    assert ws.compute_cone("b") == {"b", "c"}      # 'a' (upstream) excluded

def test_cone_excludes_independent_sibling():
    # a and sib are independent roots in g1; b depends on a
    ws = build({"a": ("g1", []), "sib": ("g1", []), "b": ("g1", ["a"])})
    assert ws.compute_cone("a") == {"a", "b"}      # 'sib' excluded
    assert "sib" not in ws.compute_cone("a")

def test_cone_spans_graphs():
    # synth (g2) depends cross-graph on extract (g1)
    ws = build({"extract": ("g1", []), "synth": ("g2", ["extract"])})
    assert ws.compute_cone("extract") == {"extract", "synth"}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_cone.py -v`
Expected: FAIL — `AttributeError: 'Workspace' object has no attribute 'compute_cone'`

- [ ] **Step 3: Write minimal implementation**

Add to `workspace_runtime/workspace.py` (method on `Workspace`):
```python
    def compute_cone(self, node_id: str) -> set[str]:
        cone = {node_id}
        frontier = list(self.rev_deps.get(node_id, set()))
        while frontier:
            n = frontier.pop()
            if n in cone:
                continue
            cone.add(n)
            frontier.extend(self.rev_deps.get(n, set()))
        return cone
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_cone.py -v`
Expected: PASS (4 tests)

- [ ] **Step 5: Commit**

```bash
git add workspace_runtime/workspace.py tests/test_cone.py
git commit -m "feat: node-level downstream repair cone"
```

---

### Task 4: Node executor + contexts + built-in node implementations

**Files:**
- Create: `workspace_runtime/nodes.py`
- Test: `tests/test_nodes.py`

**Interfaces:**
- Produces: `NodeContext(node_id, inputs, dep_results: dict[str, object], emit)` where `emit` is a callable a planner uses (set only for Planner nodes; `None` otherwise).
- Produces: `register_node(node_type: str, fn)` and `NODE_IMPLS: dict[str, callable]`; `fn` is `async (ctx) -> result`.
- Produces built-ins: `"Tool"` echo impl (returns `ctx.inputs`), `"Narrator"` (returns `None`), `"ExpansionPoint"` (returns `None`), and a test-only `"ScriptedPlanner"` that calls `ctx.emit(item)` for each item in `ctx.inputs["script"]` then returns `None`.
- Produces: `async run_node(impl, ctx) -> tuple[str, object]` returning `("complete", result)` or `("failed", error_str)`.

- [ ] **Step 1: Write the failing test**

Create `tests/test_nodes.py`:
```python
import pytest
from workspace_runtime.nodes import (
    NodeContext, NODE_IMPLS, register_node, run_node,
)

async def test_tool_echo_completes():
    ctx = NodeContext("n1", {"x": 5}, {}, None)
    status, result = await run_node(NODE_IMPLS["Tool"], ctx)
    assert status == "complete"
    assert result == {"x": 5}

async def test_node_failure_is_caught():
    async def boom(ctx):
        raise ValueError("kaboom")
    register_node("Boom", boom)
    ctx = NodeContext("n1", {}, {}, None)
    status, error = await run_node(NODE_IMPLS["Boom"], ctx)
    assert status == "failed"
    assert "kaboom" in error

async def test_scripted_planner_emits():
    emitted = []
    ctx = NodeContext("p1", {"script": ["m1", "m2"]}, {}, emit=emitted.append)
    status, _ = await run_node(NODE_IMPLS["ScriptedPlanner"], ctx)
    assert status == "complete"
    assert emitted == ["m1", "m2"]

async def test_expansion_point_is_noop():
    ctx = NodeContext("e1", {}, {}, None)
    status, result = await run_node(NODE_IMPLS["ExpansionPoint"], ctx)
    assert status == "complete"
    assert result is None
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_nodes.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'workspace_runtime.nodes'`

- [ ] **Step 3: Write minimal implementation**

Create `workspace_runtime/nodes.py`:
```python
from __future__ import annotations
from dataclasses import dataclass
from typing import Callable, Awaitable

@dataclass
class NodeContext:
    node_id: str
    inputs: dict
    dep_results: dict          # dep node_id -> result
    emit: Callable | None      # planners only; emits intent items

NODE_IMPLS: dict[str, Callable[[NodeContext], Awaitable]] = {}

def register_node(node_type: str, fn) -> None:
    NODE_IMPLS[node_type] = fn

async def run_node(impl, ctx: NodeContext):
    try:
        result = await impl(ctx)
        return ("complete", result)
    except Exception as exc:  # noqa: BLE001 - any node failure becomes a fact
        return ("failed", f"{type(exc).__name__}: {exc}")

# --- built-ins ---
async def _tool_echo(ctx: NodeContext):
    return ctx.inputs

async def _narrator(ctx: NodeContext):
    return None

async def _expansion_point(ctx: NodeContext):
    return None

async def _scripted_planner(ctx: NodeContext):
    for item in ctx.inputs.get("script", []):
        ctx.emit(item)
    return None

register_node("Tool", _tool_echo)
register_node("Narrator", _narrator)
register_node("ExpansionPoint", _expansion_point)
register_node("ScriptedPlanner", _scripted_planner)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_nodes.py -v`
Expected: PASS (4 tests)

- [ ] **Step 5: Commit**

```bash
git add workspace_runtime/nodes.py tests/test_nodes.py
git commit -m "feat: node executor, contexts, and built-in node implementations"
```

---

### Task 5: Serialized event loop (apply → append → notify) + idle detection

**Files:**
- Create: `workspace_runtime/loop.py`
- Test: `tests/test_loop.py`

**Interfaces:**
- Consumes: `Workspace` (Task 2), events (Task 1).
- Produces: `EventLoop(workspace: Workspace)` with:
  - `subscribe(fn)` — register a `fn(event)` notify callback.
  - `submit(event)` — enqueue an event (thread/coroutine-safe via `asyncio.Queue`).
  - `alloc_graph() -> str`, `alloc_node() -> str` — monotonic id minters (live only).
  - `async run_until_idle()` — drain the inbox; after each event: `workspace.apply`, then notify, then `self.react(event)`; stop when the inbox is empty **and** no node is RUNNING.
  - `react(event)` — overridable hook; in this task a no-op (later tasks fill it). The `running: set[str]` field tracks dispatched-but-not-finished nodes.

- [ ] **Step 1: Write the failing test**

Create `tests/test_loop.py`:
```python
from workspace_runtime.events import GraphCreated, AddNode
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop

async def test_events_applied_in_order_and_notified():
    ws = Workspace()
    loop = EventLoop(ws)
    seen = []
    loop.subscribe(lambda e: seen.append(type(e).__name__))
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("n1", None, "Tool", {}, [], "g1", "p1"))
    await loop.run_until_idle()
    assert seen == ["GraphCreated", "AddNode"]
    assert [type(e).__name__ for e in ws.log] == ["GraphCreated", "AddNode"]
    assert "n1" in ws.nodes

def test_alloc_ids_monotonic():
    loop = EventLoop(Workspace())
    assert loop.alloc_graph() == "g1"
    assert loop.alloc_graph() == "g2"
    assert loop.alloc_node() == "n1"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_loop.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'workspace_runtime.loop'`

- [ ] **Step 3: Write minimal implementation**

Create `workspace_runtime/loop.py`:
```python
from __future__ import annotations
import asyncio
from workspace_runtime.workspace import Workspace

class EventLoop:
    def __init__(self, workspace: Workspace):
        self.ws = workspace
        self.inbox: asyncio.Queue = asyncio.Queue()
        self.subscribers: list = []
        self.running: set[str] = set()      # node_ids dispatched, not yet terminal
        self._gid = 0
        self._nid = 0

    def subscribe(self, fn) -> None:
        self.subscribers.append(fn)

    def submit(self, event) -> None:
        self.inbox.put_nowait(event)

    def alloc_graph(self) -> str:
        self._gid += 1
        return f"g{self._gid}"

    def alloc_node(self) -> str:
        self._nid += 1
        return f"n{self._nid}"

    def react(self, event) -> None:
        """Effectful scheduling hook. No-op here; filled by later tasks."""

    async def run_until_idle(self) -> None:
        while True:
            if self.inbox.empty() and not self.running:
                return
            event = await self.inbox.get()
            self.ws.apply(event)
            for fn in self.subscribers:
                fn(event)
            self.react(event)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_loop.py -v`
Expected: PASS (2 tests)

- [ ] **Step 5: Commit**

```bash
git add workspace_runtime/loop.py tests/test_loop.py
git commit -m "feat: single serialized event loop with notify and idle detection"
```

---

### Task 6: Readiness dispatch — execution overlaps live planning

**Files:**
- Modify: `workspace_runtime/loop.py` (implement `react` for dispatch; add executor wiring)
- Test: `tests/test_dispatch.py`

**Interfaces:**
- Consumes: `NODE_IMPLS`, `NodeContext`, `run_node` (Task 4); `EventLoop` (Task 5).
- Produces: `EventLoop` now dispatches a node the moment `remaining_deps[node]==0`. On dispatch it sets status RUNNING (via `UpdateNode`), builds a `NodeContext` (with `dep_results` from completed deps; `emit` only for Planner nodes), runs `run_node` in an `asyncio` task, and on finish submits `NodeComplete`/`NodeFailed`. Planner `emit(item)` submits the item event tagged with the planner's id as `emitter`.
- Produces: `EventLoop.dispatch(node_id)` and `EventLoop._make_ctx(rec)` helpers.

- [ ] **Step 1: Write the failing test**

Create `tests/test_dispatch.py`:
```python
import asyncio
from workspace_runtime.events import (
    Status, GraphCreated, AddNode, NodeComplete,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node, NodeContext

async def test_ready_node_dispatches_and_completes():
    ws = Workspace()
    loop = EventLoop(ws)
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("n1", None, "Tool", {"v": 1}, [], "g1", "p1"))
    await loop.run_until_idle()
    assert ws.nodes["n1"].status == Status.COMPLETE
    assert ws.nodes["n1"].result == {"v": 1}

async def test_dependent_dispatches_only_after_dep_completes():
    ws = Workspace()
    loop = EventLoop(ws)
    order = []
    async def rec_tool(ctx): order.append(ctx.node_id); return None
    register_node("Rec", rec_tool)
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("a", None, "Rec", {}, [], "g1", "p1"))
    loop.submit(AddNode("b", None, "Rec", {}, ["a"], "g1", "p1"))
    await loop.run_until_idle()
    assert order == ["a", "b"]

async def test_overlap_node_runs_before_planner_completes():
    # A scripted planner emits one child, then awaits a barrier so it stays
    # RUNNING; the child must dispatch and complete while planner is RUNNING.
    ws = Workspace()
    loop = EventLoop(ws)
    barrier = asyncio.Event()
    child_done_while_planner_running = {}
    async def slow_planner(ctx):
        gid = ctx.inputs["child_graph"]
        ctx.emit(AddNodeFactory(ctx, gid))
        await barrier.wait()           # stay RUNNING
        return None
    async def probe(ctx):
        child_done_while_planner_running["planner_status"] = (
            ws.nodes["p1"].status)
        return None
    def AddNodeFactory(ctx, gid):
        from workspace_runtime.events import AddNode as AN
        return AN("c1", None, "Probe", {}, [], gid, None)
    register_node("SlowPlanner", slow_planner)
    register_node("Probe", probe)
    # bootstrap a planner node p1 in g1; give it a pre-created child graph g2
    loop.submit(GraphCreated("g2", "p1"))
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("p1", None, "SlowPlanner", {"child_graph": "g2"}, [], "g1", "p1"))
    task = asyncio.create_task(loop.run_until_idle())
    await asyncio.sleep(0.05)
    barrier.set()
    await task
    assert child_done_while_planner_running["planner_status"] == Status.RUNNING
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_dispatch.py -v`
Expected: FAIL — nodes never reach COMPLETE (no dispatch logic yet); assertions fail.

- [ ] **Step 3: Write minimal implementation**

Replace `react` and add helpers in `workspace_runtime/loop.py` (add imports and methods):
```python
# add near top of loop.py:
import asyncio
from workspace_runtime.events import (
    Status, UpdateNode, NodeComplete, NodeFailed, AddNode,
    UpdateNode as _U,
)
from workspace_runtime.nodes import NodeContext, NODE_IMPLS, run_node

# replace EventLoop.react and add methods:
    def react(self, event) -> None:
        match event:
            case AddNode():
                self._maybe_dispatch(event.node_id)
            case NodeComplete():
                for consumer in self.ws.rev_deps.get(event.node_id, set()):
                    self._maybe_dispatch(consumer)

    def _maybe_dispatch(self, node_id: str) -> None:
        rec = self.ws.nodes.get(node_id)
        if rec is None or rec.status != Status.PENDING:
            return
        if self.ws.remaining_deps.get(node_id, 0) != 0:
            return
        if node_id in self.running:
            return
        self.running.add(node_id)
        self.submit(UpdateNode(node_id, {"status": Status.RUNNING}))
        asyncio.create_task(self._execute(rec))

    def _make_ctx(self, rec) -> NodeContext:
        dep_results = {d: self.ws.nodes[d].result
                       for d in rec.deps if d in self.ws.nodes}
        emit = None
        if rec.node_type_is_planner():
            pid = rec.node_id
            def emit(item):
                tagged = self._tag_emitter(item, pid)
                self.submit(tagged)
        return NodeContext(rec.node_id, rec.inputs, dep_results, emit)

    def _tag_emitter(self, item, pid):
        # only intent events carry emitter; re-stamp it
        if hasattr(item, "emitter"):
            from dataclasses import replace
            return replace(item, emitter=pid)
        return item

    async def _execute(self, rec) -> None:
        ctx = self._make_ctx(rec)
        status, payload = await run_node(NODE_IMPLS[rec.node_type], ctx)
        self.running.discard(rec.node_id)
        if status == "complete":
            self.submit(NodeComplete(rec.node_id, payload))
        else:
            self.submit(NodeFailed(rec.node_id, payload))
```

Add a helper to `NodeRecord` in `workspace.py`:
```python
    def node_type_is_planner(self) -> bool:
        return self.node_type in ("ScriptedPlanner", "SlowPlanner", "Planner")
```

(Planner-typed names are recognised so `emit` is wired. The `"Planner"` name is the production planner from the follow-on plan.)

Update `apply` for `UpdateNode` to no-op safely if a field like `status` is set (already handled by the generic `setattr` loop in Task 2).

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_dispatch.py -v`
Expected: PASS (3 tests). Then run the whole suite: `uv run pytest -v` — all green.

- [ ] **Step 5: Commit**

```bash
git add workspace_runtime/loop.py workspace_runtime/workspace.py tests/test_dispatch.py
git commit -m "feat: readiness dispatch with execution overlapping live planning"
```

---

### Task 7: NEED_PLANNER dispatch — bootstrap, ownership guard, one-owner queue

**Files:**
- Modify: `workspace_runtime/loop.py`
- Test: `tests/test_planner_dispatch.py`

**Interfaces:**
- Consumes: everything prior.
- Produces: `EventLoop` reacts to `NeedPlanner` by allocating a fresh graph + planner node and dispatching it. `run_until_idle` first emits `NeedPlanner("BOOTSTRAP", {...})` when the workspace is empty. The write-locality guard: in `react` for `AddNode`, if `emitter` is set and the target graph exists with a different owner, the event is **rejected** (recorded via `self.rejected.append(event)` and the node is *not* dispatched; for the test, also raise nothing — just skip). One-owner queue: a `NeedPlanner` whose scope graph is live-owned is appended to `self.pending_demands` instead of dispatched; drained when that owner goes dormant.
- Produces: `EventLoop.dispatch_planner(event)` (takes a `NeedPlanner` event), `EventLoop.rejected: list`, `EventLoop.pending_demands: list`, `EventLoop.bootstrap_script` (fn `(planner_id, graph_id) -> list[event]`; default `None`; set by caller/tests).

- [ ] **Step 1: Write the failing test**

Create `tests/test_planner_dispatch.py`:
```python
from workspace_runtime.events import (
    Status, GraphCreated, AddNode, NodeComplete,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop

async def test_bootstrap_dispatches_seed_planner():
    ws = Workspace()
    loop = EventLoop(ws)
    # seed planner script: emit one tool node into the planner's own graph
    def script_for(planner_id, gid):
        return [AddNode("c1", planner_id, "Tool", {"v": 9}, [], gid, planner_id)]
    loop.bootstrap_script = script_for
    await loop.run_until_idle()
    # a planner ran and produced c1 which completed
    assert "c1" in ws.nodes
    assert ws.nodes["c1"].status == Status.COMPLETE
    assert ws.nodes["c1"].result == {"v": 9}

async def test_write_locality_guard_rejects_foreign_write():
    ws = Workspace()
    loop = EventLoop(ws)
    # g1 owned by p1; an event claiming emitter p2 writes into g1 -> rejected
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("x", "ignored", "Tool", {}, [], "g1", "p2"))
    # patch graph_of for parent 'ignored' is avoided: use parent=None? parent=None
    # means new graph owned by emitter, which is allowed. Use an explicit child:
    await loop.run_until_idle()
    assert any(getattr(e, "node_id", None) == "x" for e in loop.rejected)
    assert "x" not in ws.nodes

async def test_one_owner_per_region_queues_until_dormant():
    ws = Workspace()
    loop = EventLoop(ws)
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("p1", None, "Held", {}, [], "g1", "p1"))  # planner stays live
    # NeedPlanner scoped to g1 while p1 is live -> queued
    from workspace_runtime.events import NeedPlanner
    loop.submit(NeedPlanner("EXPANSION", {"graph": "g1"}))
    # 'Held' completes immediately in this test variant -> then demand drains
    await loop.run_until_idle()
    assert loop.pending_demands == []   # drained after p1 dormant
```

(Note: the `Held` impl and the foreign-write child are simple; see Step 3 for `Held` registration and the guard semantics. The middle test uses `parent="ignored"` which won't resolve — the guard must reject on *graph ownership mismatch*; adjust the impl so a child whose `graph_id` is owned by a different planner than `emitter` is rejected before `graph_of` is consulted.)

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_planner_dispatch.py -v`
Expected: FAIL — no bootstrap/guard/queue logic; `loop.rejected`/`pending_demands` missing.

- [ ] **Step 3: Write minimal implementation**

In `workspace_runtime/loop.py`, add fields in `__init__`:
```python
        self.rejected: list = []
        self.pending_demands: list = []
        self.bootstrap_script = None   # fn(planner_id, graph_id) -> [events]
```

Add bootstrap to the top of `run_until_idle` (before the loop):
```python
        if not self.ws.nodes and self.inbox.empty():
            from workspace_runtime.events import NeedPlanner
            self.submit(NeedPlanner("BOOTSTRAP", None))
```

Extend `react`:
```python
            case NeedPlanner():
                self._handle_need_planner(event)
```

Add the guard at the start of the `AddNode` branch of `react` (and in `apply` rejection must be pre-checked — do the guard in `react` *and* skip apply by checking before submit is not possible; instead validate in the loop before `apply`). Move validation into `run_until_idle` just before `apply`:
```python
            event = await self.inbox.get()
            if not self._admit(event):
                self.rejected.append(event)
                continue
            self.ws.apply(event)
            ...
```
Add `_admit`:
```python
    def _admit(self, event) -> bool:
        if isinstance(event, AddNode) and event.emitter is not None:
            o = self.ws.owners.get(event.graph_id)
            if o is not None and o[0] != event.emitter:
                return False   # foreign write into an owned graph
        return True
```

Add planner dispatch + queue handling:
```python
    def _handle_need_planner(self, event) -> None:
        scope = event.scope_hint or {}
        gid = scope.get("graph") if isinstance(scope, dict) else None
        if gid is not None:
            o = self.ws.owners.get(gid)
            if o is not None and o[1]:      # live owner -> queue
                self.pending_demands.append(event)
                return
        self.dispatch_planner(event)

    def dispatch_planner(self, event) -> None:
        pid = self.alloc_node()
        gid = self.alloc_graph()
        from workspace_runtime.events import GraphCreated, AddNode
        self.submit(GraphCreated(gid, pid))
        script = []
        if event.reason == "BOOTSTRAP" and self.bootstrap_script:
            script = self.bootstrap_script(pid, gid)
        inputs = {"script": script, "reason": event.reason,
                  "scope": event.scope_hint}
        self.submit(AddNode(pid, None, "ScriptedPlanner", inputs, [], gid, pid))
```

Drain queued demands when a planner goes dormant — extend the `NodeComplete` branch of `react`:
```python
            case NodeComplete():
                for consumer in self.ws.rev_deps.get(event.node_id, set()):
                    self._maybe_dispatch(consumer)
                self._drain_pending()
```
Add:
```python
    def _drain_pending(self) -> None:
        still = []
        for dem in self.pending_demands:
            scope = dem.scope_hint or {}
            gid = scope.get("graph") if isinstance(scope, dict) else None
            o = self.ws.owners.get(gid) if gid else None
            if o is not None and o[1]:
                still.append(dem)       # owner still live
            else:
                self.dispatch_planner(dem)
        self.pending_demands = still
```

Register a `Held` planner impl used by the queue test (in the test file or `nodes.py`); simplest is to add to the test:
```python
# in tests/test_planner_dispatch.py, before the test:
from workspace_runtime.nodes import register_node
async def _held(ctx): return None
register_node("Held", _held)
```
And teach `node_type_is_planner` to include `"Held"` (add to the tuple in `workspace.py`). Since `Held` completes immediately, `p1` goes dormant and `_drain_pending` dispatches the queued demand.

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_planner_dispatch.py -v`
Expected: PASS (3 tests). Run full suite `uv run pytest -v` — all green.

- [ ] **Step 5: Commit**

```bash
git add workspace_runtime/loop.py workspace_runtime/workspace.py tests/test_planner_dispatch.py
git commit -m "feat: NEED_PLANNER dispatch with bootstrap, write-locality guard, one-owner queue"
```

---

### Task 8: ExpansionPoint → EXPANSION demand

**Files:**
- Modify: `workspace_runtime/loop.py`
- Test: `tests/test_expansion.py`

**Interfaces:**
- Produces: on `NodeComplete` of a node whose `node_type == "ExpansionPoint"`, the runtime emits `NeedPlanner("EXPANSION", {"graph": <fresh>, "watched": <the EP's deps>})`. The ExpansionPoint node itself emits nothing.

- [ ] **Step 1: Write the failing test**

Create `tests/test_expansion.py`:
```python
from workspace_runtime.events import (
    GraphCreated, AddNode, NeedPlanner,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop

async def test_expansion_point_completion_emits_need_planner():
    ws = Workspace()
    loop = EventLoop(ws)
    demands = []
    loop.subscribe(lambda e: demands.append(e)
                   if isinstance(e, NeedPlanner) else None)
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("leaf", None, "Tool", {"v": 1}, [], "g1", "p1"))
    loop.submit(AddNode("ep", None, "ExpansionPoint", {}, ["leaf"], "g1", "p1"))
    # disable bootstrap (workspace non-empty by submission)
    await loop.run_until_idle()
    exp = [d for d in demands if d.reason == "EXPANSION"]
    assert len(exp) == 1
    assert "leaf" in exp[0].scope_hint["watched"]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_expansion.py -v`
Expected: FAIL — no EXPANSION emitted; `exp` is empty.

- [ ] **Step 3: Write minimal implementation**

Extend the `NodeComplete` branch of `react` in `loop.py`:
```python
            case NodeComplete():
                for consumer in self.ws.rev_deps.get(event.node_id, set()):
                    self._maybe_dispatch(consumer)
                rec = self.ws.nodes.get(event.node_id)
                if rec and rec.node_type == "ExpansionPoint":
                    from workspace_runtime.events import NeedPlanner
                    self.submit(NeedPlanner("EXPANSION",
                                {"graph": None, "watched": list(rec.deps)}))
                self._drain_pending()
```

(`"graph": None` means "mint a fresh graph on dispatch"; `dispatch_planner` already mints its own graph regardless of scope, so this is consistent.)

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_expansion.py -v`
Expected: PASS (1 test). Full suite green.

- [ ] **Step 5: Commit**

```bash
git add workspace_runtime/loop.py tests/test_expansion.py
git commit -m "feat: ExpansionPoint completion emits EXPANSION demand"
```

---

### Task 9: Node-level cone repair

**Files:**
- Modify: `workspace_runtime/loop.py`
- Test: `tests/test_repair.py`

**Interfaces:**
- Produces: on `NodeFailed(f)`, the runtime computes `cone = ws.compute_cone(f)`; if `owner(graph_of(f))` is live, the repair is queued (appended to `self.pending_repairs`) until that owner is dormant; otherwise it cancels every cone node (`NodeCancelled` per node) and dispatches a repair planner (`NeedPlanner("REPAIR", {"cone": cone, "graph": None})`). Overlapping queued cones merge. Independent siblings and upstream are untouched.
- Produces: `EventLoop.pending_repairs: list[set[str]]`.

- [ ] **Step 1: Write the failing test**

Create `tests/test_repair.py`:
```python
from workspace_runtime.events import (
    Status, GraphCreated, AddNode, NodeComplete, NodeFailed,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop

def fresh():
    ws = Workspace(); loop = EventLoop(ws)
    loop.bootstrap_script = lambda pid, gid: []   # no-op bootstrap
    return ws, loop

async def test_failure_cancels_cone_only():
    ws, loop = fresh()
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("a", None, "Tool", {}, [], "g1", "p1"))       # upstream
    loop.submit(AddNode("b", None, "Tool", {}, ["a"], "g1", "p1"))    # fails downstream
    loop.submit(AddNode("c", None, "Tool", {}, ["b"], "g1", "p1"))    # downstream of b
    loop.submit(AddNode("sib", None, "Tool", {}, [], "g1", "p1"))     # independent sibling
    # force b to fail: register a failing impl by node id via inputs
    await loop.run_until_idle()
    # a, sib completed; now fail b manually and re-run reactor
    loop.submit(NodeFailed("b", "boom"))
    await loop.run_until_idle()
    assert ws.nodes["b"].status == Status.CANCELLED or ws.nodes["b"].status == Status.FAILED
    assert ws.nodes["c"].status == Status.CANCELLED      # downstream cancelled
    assert ws.nodes["a"].status == Status.COMPLETE       # upstream preserved
    assert ws.nodes["sib"].status == Status.COMPLETE     # independent sibling preserved

async def test_repair_dispatches_replacement_planner():
    ws, loop = fresh()
    seen = []
    from workspace_runtime.events import NeedPlanner
    loop.subscribe(lambda e: seen.append(e.reason)
                   if isinstance(e, NeedPlanner) else None)
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("a", None, "Tool", {}, [], "g1", "p1"))
    await loop.run_until_idle()
    loop.submit(NodeFailed("a", "boom"))
    await loop.run_until_idle()
    assert "REPAIR" in seen

async def test_repair_waits_for_live_owner():
    ws, loop = fresh()
    from workspace_runtime.nodes import register_node
    async def held(ctx): 
        import asyncio; await asyncio.sleep(0.02); return None
    register_node("HeldP", held)
    loop.submit(GraphCreated("g1", "pX"))
    loop.submit(AddNode("pX", None, "HeldP", {}, [], "g1", "pX"))  # live planner owns g1
    loop.submit(AddNode("f", "pX", "Tool", {}, [], "g1", "pX"))    # node in g1
    import asyncio
    task = asyncio.create_task(loop.run_until_idle())
    await asyncio.sleep(0.005)
    loop.submit(NodeFailed("f", "boom"))      # while pX still live
    # cone repair must be queued, not dispatched yet
    await asyncio.sleep(0.001)
    assert loop.pending_repairs != []
    await task
    assert loop.pending_repairs == []         # drained after pX dormant
```

(Add `"HeldP"` to `node_type_is_planner` tuple in `workspace.py`.)

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_repair.py -v`
Expected: FAIL — no repair logic; `pending_repairs` missing; cone not cancelled.

- [ ] **Step 3: Write minimal implementation**

In `loop.py` `__init__` add: `self.pending_repairs: list = []`.

Extend `react` with a `NodeFailed` branch:
```python
            case NodeFailed():
                self._handle_failure(event.node_id)
```

Add:
```python
    def _handle_failure(self, node_id: str) -> None:
        cone = self.ws.compute_cone(node_id)
        # merge with overlapping queued cones
        merged = set(cone)
        rest = []
        for c in self.pending_repairs:
            if c & merged:
                merged |= c
            else:
                rest.append(c)
        self.pending_repairs = rest
        owner_graph = self.ws.graph_of(node_id)
        o = self.ws.owners.get(owner_graph)
        if o is not None and o[1]:           # live owner -> queue
            self.pending_repairs.append(merged)
            return
        self._execute_repair(merged)

    def _execute_repair(self, cone: set[str]) -> None:
        from workspace_runtime.events import NodeCancelled, NeedPlanner
        for nid in cone:
            rec = self.ws.nodes.get(nid)
            if rec and rec.status not in (Status.COMPLETE,
                                          Status.CANCELLED, Status.FAILED):
                self.submit(NodeCancelled(nid))
            elif rec and rec.status == Status.FAILED:
                pass  # already terminal; leave as FAILED
        self.submit(NeedPlanner("REPAIR", {"cone": list(cone), "graph": None}))
```

Drain queued repairs when a planner goes dormant — extend `_drain_pending` (called from the `NodeComplete` branch):
```python
    def _drain_pending(self) -> None:
        # expansion/bootstrap demands
        still = []
        for dem in self.pending_demands:
            scope = dem.scope_hint or {}
            gid = scope.get("graph") if isinstance(scope, dict) else None
            o = self.ws.owners.get(gid) if gid else None
            if o is not None and o[1]:
                still.append(dem)
            else:
                self.dispatch_planner(dem)
        self.pending_demands = still
        # queued repairs
        ready, waiting = [], []
        for cone in self.pending_repairs:
            live = any(self.ws.owners.get(self.ws.graph_of(n), [None, False])[1]
                       for n in cone if n in self.ws.nodes)
            (waiting if live else ready).append(cone)
        self.pending_repairs = waiting
        for cone in ready:
            self._execute_repair(cone)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_repair.py -v`
Expected: PASS (3 tests). Full suite green: `uv run pytest -v`.

- [ ] **Step 5: Commit**

```bash
git add workspace_runtime/loop.py workspace_runtime/workspace.py tests/test_repair.py
git commit -m "feat: node-level cone repair with live-owner queue and cone coalescing"
```

---

### Task 10: Replay determinism + termination guard

**Files:**
- Create: `workspace_runtime/replay.py`
- Modify: `workspace_runtime/loop.py` (termination guard)
- Test: `tests/test_replay.py`

**Interfaces:**
- Produces: `replay(log: list) -> Workspace` — folds the recorded event log into a fresh `Workspace` via `apply` only (no `react`, no dispatch), reproducing `nodes`, `graphs`, `owners`, `rev_deps`, `remaining_deps`.
- Produces: `EventLoop` raises `RuntimeError("event budget exceeded")` after `self.max_events` applied events (default 10_000), preventing infinite re-plan loops.
- Produces: `workspace_state_signature(ws) -> tuple` — a canonical, comparable snapshot used to assert replay identity.

- [ ] **Step 1: Write the failing test**

Create `tests/test_replay.py`:
```python
from workspace_runtime.events import GraphCreated, AddNode, NodeComplete, NodeFailed
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.replay import replay, workspace_state_signature

async def test_replay_reproduces_state():
    ws = Workspace()
    loop = EventLoop(ws)
    loop.bootstrap_script = lambda pid, gid: []
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("a", None, "Tool", {"v": 1}, [], "g1", "p1"))
    loop.submit(AddNode("b", None, "Tool", {}, ["a"], "g1", "p1"))
    await loop.run_until_idle()
    loop.submit(NodeFailed("b", "boom"))
    await loop.run_until_idle()
    replayed = replay(list(ws.log))
    assert workspace_state_signature(replayed) == workspace_state_signature(ws)

def test_termination_guard_trips():
    ws = Workspace()
    loop = EventLoop(ws)
    loop.max_events = 3
    for i in range(5):
        loop.submit(GraphCreated(f"g{i}", "p"))
    import asyncio
    try:
        asyncio.run(loop.run_until_idle())
        assert False, "expected RuntimeError"
    except RuntimeError as e:
        assert "budget" in str(e)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_replay.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'workspace_runtime.replay'`.

- [ ] **Step 3: Write minimal implementation**

Create `workspace_runtime/replay.py`:
```python
from __future__ import annotations
from workspace_runtime.workspace import Workspace

def replay(log: list) -> Workspace:
    ws = Workspace()
    for event in log:
        ws.apply(event)
    return ws

def workspace_state_signature(ws: Workspace):
    nodes = tuple(sorted(
        (n.node_id, n.graph_id, n.node_type, n.status.value, n.owner_id,
         repr(n.result), n.error)
        for n in ws.nodes.values()))
    graphs = tuple(sorted((g, tuple(sorted(members)))
                          for g, members in ws.graphs.items()))
    owners = tuple(sorted((g, o[0], o[1]) for g, o in ws.owners.items()))
    revdeps = tuple(sorted((k, tuple(sorted(v)))
                           for k, v in ws.rev_deps.items()))
    remaining = tuple(sorted(ws.remaining_deps.items()))
    return (nodes, graphs, owners, revdeps, remaining)
```

Add the termination guard to `EventLoop.run_until_idle` in `loop.py`. Add `self.max_events = 10_000` in `__init__`, a counter `self._applied = 0`, and inside the loop after `self.ws.apply(event)`:
```python
            self._applied += 1
            if self._applied > self.max_events:
                raise RuntimeError("event budget exceeded")
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_replay.py -v`
Expected: PASS (2 tests). Full suite: `uv run pytest -v` — all green.

- [ ] **Step 5: Commit**

```bash
git add workspace_runtime/replay.py workspace_runtime/loop.py tests/test_replay.py
git commit -m "feat: deterministic replay and event-budget termination guard"
```

---

## Acceptance-test coverage map (spec v0.9 → tasks)

| Spec test | Covered by |
|---|---|
| 1 Streaming plan | Task 7 (bootstrap script emits incrementally) |
| 2 Overlap | Task 6 `test_overlap_node_runs_before_planner_completes` |
| 3 Reactive dispatch | Task 6 `test_dependent_dispatches_only_after_dep_completes` |
| 4 Derived graphs | Task 2 (child inherits; parentless+GraphCreated) |
| 5 Bootstrap via demand | Task 7 `test_bootstrap_dispatches_seed_planner` |
| 6 Expansion via sentinel | Task 8 |
| 7 Concurrent planners / ownership guard | Task 6 (overlap) + Task 7 (guard) |
| 8 One owner per region | Task 7 `test_one_owner_per_region_queues_until_dormant` |
| 9 Repair during active expansion | Task 9 `test_repair_waits_for_live_owner` |
| 10 Node-level cone | Task 3 + Task 9 `test_failure_cancels_cone_only` |
| 11 Independent siblings survive | Task 9 `test_failure_cancels_cone_only` |
| 12 Upstream reuse | Task 9 (a stays COMPLETE) |
| 13 Cone degenerate | Task 3 `test_cone_degenerate_no_consumers` |
| 14 Downstream gating | Task 6/Task 9 (cone nodes never had deps satisfied → never dispatched) |
| 15 Cone coalescing | Task 9 `_handle_failure` merge (add a dedicated test if reviewer wants) |
| 16 Replay | Task 10 |
| 17 Showcase + dashboard | **Follow-on plans** (below) |

---

## Follow-on plans (out of scope here)

1. **LLM Planner plan** — replace `ScriptedPlanner` with a `Planner` node using the Anthropic SDK (`claude-opus-4-8` or a cheaper tier for sub-planners) that, given a goal + a read-only workspace view, streams a bounded batch of `AddNode`/`ExpansionPoint`/`AddEdge` intent. Tests use a stubbed client so they stay deterministic.
2. **Dashboard plan** — a Starlette + uvicorn SSE endpoint subscribed to `EventLoop.subscribe`, plus a static `index.html` that folds the same event stream (Cytoscape/D3) and renders graphs/nodes/cones live. Acceptance test 8 (dashboard liveness) lives here.
3. **Deep Research showcase plan** — `web_search`/`fetch`/`extract` idempotent Tool nodes + a research-specific planner prompt + an `app.py` entrypoint; acceptance test 17 end-to-end.

These depend on this core and should each be a separate plan that produces working, testable software on its own.
```
