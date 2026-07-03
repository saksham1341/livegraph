# LLM Planner (Plan 2) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the `ScriptedPlanner` stub with a real `Planner` node backed by the Anthropic SDK that, given a goal + a workspace view, streams a bounded batch of `ADD_NODE`/`ExpansionPoint`/`ADD_EDGE` intent into the live workspace — and close the two runtime seams the real planner needs (graph auto-minting on parentless emit; write-locality on every intent mutation).

**Architecture:** The runtime gains a planner-facing context API (`ctx.add_node` / `ctx.add_expansion_point`) that mints node ids, mints a graph + `GRAPH_CREATED` when a node is rooted parentless (seam #1), and tags emitted intent with the planner's id. A new `planning.py` calls `client.messages.parse()` (async, `claude-opus-4-8`, adaptive thinking) to turn a goal + view into a validated `PlanBatch` (Pydantic). The `Planner` node translates that batch into `add_node`/`add_expansion_point` calls, mapping planner-local ids to runtime ids. Repair planners receive the cancelled cone + surviving results so they re-plan reusing survivors. Determinism is preserved: the LLM runs only live; replay folds the emitted events (assumption A3). Tests inject a stub planner — no network.

**Tech Stack:** Python 3.11+, asyncio, the core runtime from Plan 1 (`workspace_runtime/*`), `anthropic` (AsyncAnthropic, `messages.parse`), `pydantic`. `pytest` + `pytest-asyncio`.

## Global Constraints

- Model is **`claude-opus-4-8`** — exact string, no date suffix. Do not substitute another model.
- Use the **async** client: `from anthropic import AsyncAnthropic`; every SDK call is `await`ed. The runtime is a single asyncio loop.
- Structured output via **`await client.messages.parse(..., output_format=PlanBatch)`** → `.parsed_output` (a validated Pydantic object). Do **not** use forced `tool_choice` or the deprecated `output_format` top-level param.
- Adaptive thinking: pass `thinking={"type": "adaptive"}` on the planning call. Do **not** pass `budget_tokens`, `temperature`, `top_p`, or `top_k` (all 400 on Opus 4.8).
- `max_tokens=16000`, non-streaming (a bounded plan batch is well under the timeout).
- **Determinism (A3):** the planner's LLM call happens only during live `forward()`. Replay reconstructs state from the emitted `ADD_NODE`/`GRAPH_CREATED`/… events, never by re-running the planner. Never call the LLM inside `apply()` or replay.
- **Tests never hit the network.** The `Planner` node resolves its planning function from an injectable module hook (`planning.set_planner(fn)`); tests set a deterministic stub. The real Anthropic call is exercised only by a manual smoke script, not in the pytest suite.
- `Write`/`Edit` tools are blocked by the repo's worktree guard — write every file via `Bash` heredocs. Run tests with `uv run pytest`.
- Commit only the files each task lists.

---

### Task 1: Runtime seams — graph auto-minting, planner emit API, full write-locality

**Files:**
- Modify: `workspace_runtime/nodes.py` (extend `NodeContext` with planner helpers)
- Modify: `workspace_runtime/loop.py` (emit API + `_admit` on all intent)
- Test: `tests/test_planner_ctx.py`

**Interfaces:**
- `NodeContext` gains two optional fields: `add_node: Callable | None = None`, `add_expansion_point: Callable | None = None` (set only for planner nodes; `None` otherwise).
- `EventLoop._planner_add_node(pid, node_type, inputs, deps=None, parent=None) -> str` — allocates a node id; if `parent is None` mints a graph id + emits `GraphCreated(gid, owner=pid)`, else `gid = graph_of(parent)`; emits `AddNode(nid, parent, node_type, inputs, deps, gid, emitter=pid)`; returns `nid`.
- `EventLoop._planner_add_expansion_point(pid, deps) -> str` — same, always parentless, `node_type="ExpansionPoint"`, `deps` = watched ids.
- `EventLoop._admit(event)` now guards `AddNode`, `UpdateNode`, `DeleteNode`, `AddEdge`, `DeleteEdge` (any event with a non-None `emitter`) against ownership of the affected graph; runtime facts and `emitter is None` events are exempt.

- [ ] **Step 1: Write the failing test** — create `tests/test_planner_ctx.py`:
```python
import asyncio
from workspace_runtime.events import (
    Status, GraphCreated, AddNode, UpdateNode, AddEdge,
)
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node

async def test_parentless_add_mints_graph_owned_by_planner():
    ws = Workspace()
    loop = EventLoop(ws)
    created = {}
    async def rooting_planner(ctx):
        nid = ctx.add_node("Tool", {"v": 1})          # parentless -> new graph
        created["child"] = nid
        return None
    register_node("RootingPlanner", rooting_planner)
    # RootingPlanner must be recognized as a planner so ctx.add_node is wired:
    # (added to the tuple in Step 3)
    loop.submit(GraphCreated("g1", "P"))
    loop.submit(AddNode("P", None, "RootingPlanner", {}, [], "g1", "P"))
    await loop.run_until_idle()
    child = created["child"]
    assert ws.nodes[child].status == Status.COMPLETE
    assert ws.nodes[child].result == {"v": 1}
    cg = ws.graph_of(child)
    assert cg != "g1"                                  # a freshly minted graph
    assert ws.owns("P", cg)                            # owned by the planner

async def test_write_locality_rejects_foreign_update_and_edge():
    ws = Workspace()
    loop = EventLoop(ws)
    loop.submit(GraphCreated("g1", "p1"))
    loop.submit(AddNode("a", None, "Tool", {}, [], "g1", "p1"))   # owned by p1
    loop.submit(UpdateNode("a", {"inputs": {"x": 9}}, emitter="p2"))  # foreign
    loop.submit(AddEdge("a", "a", emitter="p2"))                      # foreign
    await loop.run_until_idle()
    kinds = [type(e).__name__ for e in loop.rejected]
    assert kinds.count("UpdateNode") == 1
    assert kinds.count("AddEdge") == 1
```

- [ ] **Step 2: Run to verify it fails** — `uv run pytest tests/test_planner_ctx.py -v` → FAIL (`ctx.add_node` is None / not wired; foreign writes admitted).

- [ ] **Step 3: Implement.** In `workspace_runtime/nodes.py`, extend `NodeContext` (keep existing fields, add two):
```python
@dataclass
class NodeContext:
    node_id: str
    inputs: dict
    dep_results: dict
    emit: Callable | None
    add_node: Callable | None = None
    add_expansion_point: Callable | None = None
```
In `workspace_runtime/workspace.py`, add `"RootingPlanner"` and `"Planner"` to the `node_type_is_planner` tuple (Planner is added here so later tasks don't touch this file):
```python
    def node_type_is_planner(self) -> bool:
        return self.node_type in ("ScriptedPlanner", "SlowPlanner", "Planner",
                                  "HeldPlanner", "RootingPlanner")
```
In `workspace_runtime/loop.py`: import `UpdateNode, DeleteNode, AddEdge, DeleteEdge` (some already imported — ensure all five intent types plus `GraphCreated`, `AddNode` are imported). Replace `_admit` and add the two helpers; wire them in `_make_ctx`.
```python
    def _admit(self, event) -> bool:
        emitter = getattr(event, "emitter", None)
        if emitter is None:
            return True
        if isinstance(event, AddNode):
            gid = event.graph_id
        elif isinstance(event, (UpdateNode, DeleteNode)):
            rec = self.ws.nodes.get(event.node_id)
            gid = rec.graph_id if rec else None
        elif isinstance(event, AddEdge):
            rec = self.ws.nodes.get(event.to)
            gid = rec.graph_id if rec else None
        elif isinstance(event, DeleteEdge):
            rec = self.ws.nodes.get(event.to)
            gid = rec.graph_id if rec else None
        else:
            return True
        if gid is None:
            return True
        o = self.ws.owners.get(gid)
        return not (o is not None and o[0] != emitter)

    def _planner_add_node(self, pid, node_type, inputs, deps=None, parent=None) -> str:
        deps = list(deps or [])
        nid = self.alloc_node()
        if parent is None:
            gid = self.alloc_graph()
            self.submit(GraphCreated(gid, pid))
        else:
            gid = self.ws.graph_of(parent)
        self.submit(AddNode(nid, parent, node_type, inputs, deps, gid, pid))
        return nid

    def _planner_add_expansion_point(self, pid, deps) -> str:
        nid = self.alloc_node()
        gid = self.alloc_graph()
        self.submit(GraphCreated(gid, pid))
        self.submit(AddNode(nid, None, "ExpansionPoint", {}, list(deps), gid, pid))
        return nid
```
Update `_make_ctx` to set the helpers for planner nodes:
```python
    def _make_ctx(self, rec) -> NodeContext:
        dep_results = {d: self.ws.nodes[d].result
                       for d in rec.deps if d in self.ws.nodes}
        emit = None
        add_node = None
        add_ep = None
        if rec.node_type_is_planner():
            pid = rec.node_id
            def emit(item, _pid=pid):
                self.submit(self._tag_emitter(item, _pid))
            def add_node(node_type, inputs, deps=None, parent=None, _pid=pid):
                return self._planner_add_node(_pid, node_type, inputs, deps, parent)
            def add_ep(deps, _pid=pid):
                return self._planner_add_expansion_point(_pid, deps)
        return NodeContext(rec.node_id, rec.inputs, dep_results, emit,
                           add_node=add_node, add_expansion_point=add_ep)
```

- [ ] **Step 4: Run tests** — `uv run pytest tests/test_planner_ctx.py -v` → PASS (2). Then `uv run pytest -q` → full suite green (existing tests unaffected: they use explicit graph ids and `emitter`-owned writes).

- [ ] **Step 5: Commit**
```bash
git add workspace_runtime/nodes.py workspace_runtime/workspace.py workspace_runtime/loop.py tests/test_planner_ctx.py
git commit -m "feat: planner ctx API (graph auto-minting, add_node/add_expansion_point) + full write-locality"
```

---

### Task 2: Plan schema + Anthropic planning call (injectable, stub-testable)

**Files:**
- Create: `workspace_runtime/planning.py`
- Test: `tests/test_planning.py`

**Interfaces:**
- Pydantic models: `WorkItem(id:str, node_type:str, inputs:dict, deps:list[str]=[], parent:str|None=None)`, `ExpansionSpec(watches:list[str])`, `PlanBatch(nodes:list[WorkItem], expansions:list[ExpansionSpec]=[])`.
- `async def anthropic_planner(goal:str, view:dict) -> PlanBatch` — the real call (`AsyncAnthropic().messages.parse`, `claude-opus-4-8`, adaptive thinking). Not exercised in the pytest suite.
- `set_planner(fn)` / `get_planner() -> Callable` — module hook the `Planner` node calls; defaults to `anthropic_planner`. Tests override with a stub.
- `SYSTEM_PROMPT: str` — the planner system prompt (bounded batch + gated depth guidance).

- [ ] **Step 1: Add deps.** Run: `uv add anthropic pydantic`. Confirm `pyproject.toml` now lists them under `[project].dependencies` (these are runtime deps, not dev deps).

- [ ] **Step 2: Write the failing test** — create `tests/test_planning.py`:
```python
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem, ExpansionSpec, set_planner, get_planner

def test_planbatch_validates_and_roundtrips():
    b = PlanBatch(
        nodes=[
            WorkItem(id="s1", node_type="web_search", inputs={"q": "x"}),
            WorkItem(id="f1", node_type="fetch", inputs={}, deps=["s1"]),
        ],
        expansions=[ExpansionSpec(watches=["f1"])],
    )
    assert b.nodes[1].deps == ["s1"]
    assert b.expansions[0].watches == ["f1"]

def test_planner_hook_is_injectable():
    async def stub(goal, view):
        return PlanBatch(nodes=[WorkItem(id="n", node_type="Tool", inputs={"g": goal})])
    set_planner(stub)
    assert get_planner() is stub

def test_default_planner_is_the_anthropic_one():
    # Reset to default; do NOT call it (no network in tests).
    set_planner(planning.anthropic_planner)
    assert get_planner() is planning.anthropic_planner
```

- [ ] **Step 3: Run to verify it fails** — `uv run pytest tests/test_planning.py -v` → FAIL (`ModuleNotFoundError: workspace_runtime.planning`).

- [ ] **Step 4: Implement** — create `workspace_runtime/planning.py`:
```python
from __future__ import annotations
from pydantic import BaseModel

class WorkItem(BaseModel):
    id: str
    node_type: str
    inputs: dict
    deps: list[str] = []
    parent: str | None = None

class ExpansionSpec(BaseModel):
    watches: list[str]

class PlanBatch(BaseModel):
    nodes: list[WorkItem]
    expansions: list[ExpansionSpec] = []

SYSTEM_PROMPT = """You are a planner node in a streaming execution runtime.
Given a GOAL and a workspace VIEW, emit a BOUNDED batch of work as a PlanBatch.

Rules:
- Each node has a planner-local `id` unique within this batch, a `node_type`, an
  `inputs` dict, `deps` (local ids or existing workspace node ids it consumes),
  and an optional `parent` (a local id; omit/null to root a new independent graph).
- Emit a BOUNDED batch. Do NOT enumerate the whole plan. Express depth by adding
  ExpansionSpec entries that `watch` the leaf ids whose results should drive the
  next planning layer — a follow-up planner runs when they complete.
- Independent sub-tasks should be separate root graphs (parent = null) so they run
  in parallel and repair stays localized.
- Use only node_types available in this workspace (see the VIEW).
- List nodes in dependency order: a node's `deps`/`parent` must appear earlier in
  the batch (or already exist in the workspace VIEW).
"""

_PLANNER = None

def set_planner(fn) -> None:
    global _PLANNER
    _PLANNER = fn

def get_planner():
    return _PLANNER if _PLANNER is not None else anthropic_planner

async def anthropic_planner(goal: str, view: dict) -> PlanBatch:
    from anthropic import AsyncAnthropic
    client = AsyncAnthropic()
    user = (
        f"GOAL:\n{goal}\n\n"
        f"WORKSPACE VIEW (available node types, current scope, and — for repair — "
        f"the cancelled work and surviving results you may depend on):\n{view}\n\n"
        f"Emit the next bounded PlanBatch."
    )
    resp = await client.messages.parse(
        model="claude-opus-4-8",
        max_tokens=16000,
        thinking={"type": "adaptive"},
        system=SYSTEM_PROMPT,
        messages=[{"role": "user", "content": user}],
        output_format=PlanBatch,
    )
    return resp.parsed_output
```

- [ ] **Step 5: Run tests** — `uv run pytest tests/test_planning.py -v` → PASS (3). Full suite green.

- [ ] **Step 6: Commit**
```bash
git add pyproject.toml uv.lock workspace_runtime/planning.py tests/test_planning.py
git commit -m "feat: PlanBatch schema + injectable Anthropic planning call"
```

---

### Task 3: The `Planner` node — translate a PlanBatch into live intent

**Files:**
- Create: `workspace_runtime/planner_node.py`
- Modify: `workspace_runtime/loop.py` (dispatch `Planner` instead of `ScriptedPlanner`; carry the goal)
- Test: `tests/test_planner_node.py`

**Interfaces:**
- `planner_node.py` registers node type `"Planner"`: `async def planner_forward(ctx)` reads `ctx.inputs["goal"]` and `ctx.inputs["view"]`, calls `await planning.get_planner()(goal, view)` to get a `PlanBatch`, then translates it: for each `WorkItem` (in order) it resolves `parent`/`deps` local ids to runtime ids (a dep already present in the workspace is passed through unchanged), calls `ctx.add_node(...)`, and records the mapping; for each `ExpansionSpec` it calls `ctx.add_expansion_point(resolved_watches)`.
- `EventLoop.goal: str = ""` — the overall goal, set by the app; `dispatch_planner` now emits a `Planner` node with `inputs={"goal": self.goal, "reason": ..., "scope": ..., "view": <view>}`.

- [ ] **Step 1: Write the failing test** — create `tests/test_planner_node.py`:
```python
from workspace_runtime.events import Status
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem, ExpansionSpec
import workspace_runtime.planner_node  # registers "Planner"

def fresh(goal="find things"):
    ws = Workspace(); loop = EventLoop(ws); loop.goal = goal
    return ws, loop

async def test_planner_translates_batch_into_running_graph():
    async def stub(goal, view):
        # two independent roots + a synthesis depending on both
        return PlanBatch(nodes=[
            WorkItem(id="a", node_type="Tool", inputs={"v": 1}),
            WorkItem(id="b", node_type="Tool", inputs={"v": 2}),
            WorkItem(id="c", node_type="Tool", inputs={"v": 3}, deps=["a", "b"]),
        ])
    planning.set_planner(stub)
    ws, loop = fresh()
    await loop.run_until_idle()   # empty ws -> BOOTSTRAP -> Planner
    tools = [n for n in ws.nodes.values() if n.node_type == "Tool"]
    assert len(tools) == 3
    assert all(n.status == Status.COMPLETE for n in tools)
    # 'c' depended on the other two and still completed (deps resolved)
    c = next(n for n in tools if n.result == {"v": 3})
    assert c.status == Status.COMPLETE

async def test_planner_places_expansion_point():
    demands = []
    from workspace_runtime.events import NeedPlanner
    async def stub(goal, view):
        return PlanBatch(
            nodes=[WorkItem(id="leaf", node_type="Tool", inputs={"v": 1})],
            expansions=[ExpansionSpec(watches=["leaf"])],
        )
    planning.set_planner(stub)
    ws, loop = fresh()
    loop.subscribe(lambda e: demands.append(e.reason)
                   if isinstance(e, NeedPlanner) else None)
    await loop.run_until_idle()
    assert "EXPANSION" in demands
```

- [ ] **Step 2: Run to verify it fails** — `uv run pytest tests/test_planner_node.py -v` → FAIL (no `"Planner"` impl; dispatch still uses `ScriptedPlanner`, `loop.goal` missing).

- [ ] **Step 3: Implement** — create `workspace_runtime/planner_node.py`:
```python
from __future__ import annotations
from workspace_runtime.nodes import register_node
from workspace_runtime import planning

async def planner_forward(ctx):
    goal = ctx.inputs.get("goal", "")
    view = ctx.inputs.get("view", {})
    batch = await planning.get_planner()(goal, view)
    local_to_real: dict[str, str] = {}

    def resolve(ref: str) -> str:
        return local_to_real.get(ref, ref)   # unknown ref = an existing ws node id

    for item in batch.nodes:
        parent = resolve(item.parent) if item.parent else None
        deps = [resolve(d) for d in item.deps]
        real = ctx.add_node(item.node_type, item.inputs, deps=deps, parent=parent)
        local_to_real[item.id] = real

    for exp in batch.expansions:
        ctx.add_expansion_point([resolve(w) for w in exp.watches])
    return None

register_node("Planner", planner_forward)
```
In `workspace_runtime/loop.py`: add `self.goal = ""` in `__init__`, and change `dispatch_planner` to emit a `Planner` node carrying the goal + a view (replace the `ScriptedPlanner` + `script` construction):
```python
    def dispatch_planner(self, event) -> None:
        pid = self.alloc_node()
        gid = self.alloc_graph()
        self.submit(GraphCreated(gid, pid))
        # Back-compat: Plan-1 tests set `bootstrap_script` and expect the old
        # ScriptedPlanner path. Honor it when present; otherwise dispatch the real
        # Planner node (bootstrap, repair, and expansion).
        if event.reason == "BOOTSTRAP" and self.bootstrap_script is not None:
            script = self.bootstrap_script(pid, gid)
            inputs = {"script": script, "reason": event.reason, "scope": event.scope_hint}
            self.submit(AddNode(pid, None, "ScriptedPlanner", inputs, [], gid, pid))
            return
        inputs = {"goal": self.goal, "reason": event.reason,
                  "scope": event.scope_hint, "view": self._planner_view(event)}
        self.submit(AddNode(pid, None, "Planner", inputs, [], gid, pid))

    def _planner_view(self, event) -> dict:
        # Minimal view for bootstrap/expansion; repair enriches this in Task 4.
        return {"reason": event.reason, "scope": event.scope_hint}
```
(The back-compat branch keeps `test_bootstrap_dispatches_seed_planner` — which sets `bootstrap_script` — on the old ScriptedPlanner path unchanged. Every other dispatch (repair, expansion, and any bootstrap without a `bootstrap_script`) now spawns a real `Planner`; Step 4 adds an autouse fixture so those default to a network-free empty batch, preserving the old empty-planner behavior the Plan-1 tests assume.)

- [ ] **Step 4: Prevent cross-test planner pollution with an autouse fixture.** Now that most dispatches spawn a real `Planner`, add `tests/conftest.py` so every test starts from a network-free empty-batch planner; tests needing specific behavior override it inside the test (as Tasks 3–5 do). Import-time global sets are fragile (module import order decides the winner) — an autouse fixture runs fresh before each test:
```python
import pytest
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch

@pytest.fixture(autouse=True)
def _default_stub_planner():
    async def _empty(goal, view):
        return PlanBatch(nodes=[])
    planning.set_planner(_empty)
    yield
```
A dispatched `Planner` then emits nothing by default — equivalent to the old empty-`ScriptedPlanner` behavior the Plan-1 tests assume (it still goes dormant and drains queued demands). Tests that call `planning.set_planner(...)` inside the test body still win. No existing test file needs editing.

- [ ] **Step 5: Run tests** — `uv run pytest tests/test_planner_node.py -v` → PASS (2). Then `uv run pytest -q` → FULL suite green. With the autouse fixture (Step 4) and the `bootstrap_script` back-compat branch (Step 3), no Plan-1 test needs editing. If one still fails, the failure names the exact gap — fix the runtime/fixture, do not weaken the test.

- [ ] **Step 6: Commit**
```bash
git add workspace_runtime/planner_node.py workspace_runtime/loop.py tests/test_planner_node.py tests/conftest.py
git commit -m "feat: Planner node translates a PlanBatch into live intent; dispatch uses it"
```

---

### Task 4: Repair planner view — cone + survivors → survivor reuse

**Files:**
- Modify: `workspace_runtime/loop.py` (`_planner_view` enriches REPAIR)
- Test: `tests/test_repair_reuse.py`

**Interfaces:**
- For a `REPAIR` demand, `_planner_view(event)` returns `{"reason": "REPAIR", "cancelled": [...], "survivors": {...}}` where `cancelled` is a list of `{"id", "node_type", "inputs", "deps"}` for the cone nodes (so the planner knows what to re-create), and `survivors` maps each **completed** node id that a cone node depended on (but that is itself outside the cone) to its result. The repair `Planner` then re-emits work that `deps` on those surviving real ids.
- `dispatch_planner` passes the cone to `_planner_view` for REPAIR. The cone is available on the `NeedPlanner{REPAIR}` event's `scope_hint` (`{"cone": [...], "graph": None}`) already emitted by `_execute_repair`.

- [ ] **Step 1: Write the failing test** — create `tests/test_repair_reuse.py`:
```python
import asyncio
from workspace_runtime.events import Status, GraphCreated, AddNode, NodeFailed
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem
import workspace_runtime.planner_node  # registers "Planner"

async def _fail(ctx):
    raise RuntimeError("boom")
register_node("FailTool", _fail)

async def test_repair_planner_reuses_surviving_upstream():
    ws = Workspace(); loop = EventLoop(ws); loop.goal = "g"
    seen_view = {}
    # Repair stub: read the survivors from the view and re-plan a replacement
    # that depends on a surviving upstream node id.
    async def repair_stub(goal, view):
        if view.get("reason") != "REPAIR":
            return PlanBatch(nodes=[])
        seen_view.update(view)
        survivor_id = next(iter(view["survivors"]))          # the completed upstream
        return PlanBatch(nodes=[
            WorkItem(id="redo", node_type="Tool", inputs={"v": 99}, deps=[survivor_id]),
        ])
    planning.set_planner(repair_stub)
    # ScriptedPlanner P owns g1 and scripts: upstream 'a' (Tool, completes) ->
    # 'b' (FailTool, fails); 'c' depends on 'b'. ScriptedPlanner is a built-in
    # planner impl, so its ctx.emit is wired and its emits are tagged with "P".
    loop.submit(GraphCreated("g1", "P"))
    loop.submit(AddNode("P", None, "ScriptedPlanner", {"script": [
        AddNode("a", "P", "Tool", {"v": 1}, [], "g1", "P"),
        AddNode("b", "P", "FailTool", {}, ["a"], "g1", "P"),
        AddNode("c", "P", "Tool", {}, ["b"], "g1", "P"),
    ]}, [], "g1", "P"))
    await loop.run_until_idle()
    # A repair planner ran, saw survivor 'a', and re-created work depending on it:
    assert "survivors" in seen_view
    assert "a" in seen_view["survivors"]
    assert seen_view["survivors"]["a"] == {"v": 1}
    redo = [n for n in ws.nodes.values()
            if n.node_type == "Tool" and n.result == {"v": 99}]
    assert len(redo) == 1
    assert "a" in redo[0].deps            # reused the surviving upstream
    assert ws.nodes["a"].status == Status.COMPLETE   # survivor untouched
```

- [ ] **Step 2: Run to verify it fails** — `uv run pytest tests/test_repair_reuse.py -v` → FAIL (`_planner_view` returns no `survivors`; the repair planner can't find them).

- [ ] **Step 3: Implement** — in `workspace_runtime/loop.py`, replace `_planner_view`:
```python
    def _planner_view(self, event) -> dict:
        if event.reason != "REPAIR":
            return {"reason": event.reason, "scope": event.scope_hint}
        scope = event.scope_hint or {}
        cone = set(scope.get("cone", []))
        cancelled = []
        survivor_ids = set()
        for nid in cone:
            rec = self.ws.nodes.get(nid)
            if rec is None:
                continue
            cancelled.append({"id": nid, "node_type": rec.node_type,
                              "inputs": rec.inputs, "deps": list(rec.deps)})
            for d in rec.deps:
                if d not in cone:
                    survivor_ids.add(d)          # depended-on, outside the cone
        survivors = {}
        for d in survivor_ids:
            rec = self.ws.nodes.get(d)
            if rec is not None and rec.status == Status.COMPLETE:
                survivors[d] = rec.result
        return {"reason": "REPAIR", "cancelled": cancelled, "survivors": survivors}
```
(No other change: `dispatch_planner` already calls `self._planner_view(event)`, and the repair `Planner` node — same `planner_node.py` — resolves deps by passing through ids not in its local map, so a survivor real id in `deps` is used directly.)

- [ ] **Step 4: Run tests** — `uv run pytest tests/test_repair_reuse.py -v` → PASS. Full suite green.

- [ ] **Step 5: Commit**
```bash
git add workspace_runtime/loop.py tests/test_repair_reuse.py
git commit -m "feat: repair planner view exposes cancelled cone + surviving results for reuse"
```

---

### Task 5: End-to-end deterministic integration + manual real-client smoke script

**Files:**
- Create: `tests/test_llm_planner_e2e.py`
- Create: `scripts/smoke_planner.py` (manual; not run by pytest)
- Test: `tests/test_llm_planner_e2e.py`

**Interfaces:**
- End-to-end: with a multi-layer stub planner (bootstrap batch that places an ExpansionPoint; the expansion layer emits a synthesis node), assert the whole tree runs to completion via the real dispatch/expansion path — no `ScriptedPlanner`.
- `scripts/smoke_planner.py` boots the loop with `planning`'s default (real Anthropic) planner and a trivial goal, printing the resulting node tree. It requires network + credentials and is invoked by hand.

- [ ] **Step 1: Write the failing test** — create `tests/test_llm_planner_e2e.py`:
```python
from workspace_runtime.events import Status, NeedPlanner
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch, WorkItem, ExpansionSpec
import workspace_runtime.planner_node

async def test_bootstrap_then_expansion_runs_end_to_end():
    calls = {"n": 0}
    async def layered(goal, view):
        calls["n"] += 1
        if calls["n"] == 1:            # bootstrap layer
            return PlanBatch(
                nodes=[WorkItem(id="s", node_type="Tool", inputs={"v": 1})],
                expansions=[ExpansionSpec(watches=["s"])],
            )
        # expansion layer: a follow-up node
        return PlanBatch(nodes=[WorkItem(id="syn", node_type="Tool", inputs={"v": 2})])
    planning.set_planner(layered)
    ws = Workspace(); loop = EventLoop(ws); loop.goal = "research X"
    await loop.run_until_idle()
    # bootstrap planner, its Tool 's', an ExpansionPoint, an expansion planner, and 'syn'
    assert calls["n"] >= 2                                  # at least two planning layers
    tools = [n for n in ws.nodes.values() if n.node_type == "Tool"]
    assert {frozenset(t.result.items()) for t in tools} >= {
        frozenset({("v", 1)}), frozenset({("v", 2)})}
    assert all(n.status in (Status.COMPLETE,) for n in tools)
```

- [ ] **Step 2: Run to verify it fails** — `uv run pytest tests/test_llm_planner_e2e.py -v` → it should already PASS if Tasks 1–4 are correct (the machinery exists). If it fails, the failure pinpoints an integration gap (expansion not re-dispatching a `Planner`, or the view missing the goal) — fix in the relevant task, do not weaken the test.

- [ ] **Step 3: Write the manual smoke script** — create `scripts/smoke_planner.py`:
```python
"""Manual smoke test: runs the REAL Anthropic planner. Requires ANTHROPIC creds + network.
Run: uv run python scripts/smoke_planner.py
Not part of the pytest suite (no network in CI)."""
import asyncio
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop
from workspace_runtime.nodes import register_node
import workspace_runtime.planner_node  # registers "Planner"

async def _echo(ctx):
    # Stand-in tool so the plan actually runs without real web tools (Plan 4 adds those).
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
```

- [ ] **Step 4: Run the deterministic test** — `uv run pytest tests/test_llm_planner_e2e.py -v` → PASS. Full suite `uv run pytest -q` → green. (Do NOT run `scripts/smoke_planner.py` in CI — it needs network + credentials; run it by hand to eyeball a real plan.)

- [ ] **Step 5: Commit**
```bash
git add tests/test_llm_planner_e2e.py scripts/smoke_planner.py
git commit -m "feat: end-to-end LLM-planner integration test + manual real-client smoke script"
```

---

## Coverage map (KNOWN_GAPS Plan-2 items → tasks)

| KNOWN_GAPS seam | Closed by |
|---|---|
| #1 Runtime graph auto-minting on parentless emit | Task 1 (`_planner_add_node` mints graph + `GraphCreated`) |
| #2 Write-locality on all intent mutations (not just AddNode) | Task 1 (`_admit` guards UpdateNode/DeleteNode/AddEdge/DeleteEdge) |
| #3 Survivor reuse by repair (workspace view + repair script) | Task 4 (`_planner_view` exposes cone + survivors; repair planner deps on survivor ids) |
| Real LLM planner replacing ScriptedPlanner | Tasks 2–3, 5 |

Not in scope (later plans): the real `web_search`/`fetch`/`extract` tools + research prompt (Plan 4); the SSE dashboard + `GRAPH_COMPLETE` emission (Plan 3). This plan's `Planner` emits whatever `node_type`s the plan names; Plan 4 registers the real tool implementations.
