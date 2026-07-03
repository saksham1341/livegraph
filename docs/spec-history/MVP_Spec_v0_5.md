# Workspace Runtime — MVP Spec v0.5

**Goal:** Validate the core mechanism — a planner that *streams* mutations into a *live* workspace while execution runs concurrently, with in-place re-planning (repair) and deterministic replay — driven by a single **reactive event log**. Plus a **live dashboard** to watch it and **one showcase deliverable** to prove it's useful.

**The one claim this MVP exists to prove:** a node can begin executing *before the planner has finished planning*, and re-planning *patches the live graph* instead of rebuilding it.

**v0.5 change:** planning is now **demand-driven**. A single `NEED_PLANNER` event is the universal trigger for *all* planner dispatch — **bootstrap** (executor emits it on an empty workspace), **repair** (`NODE_FAILED`), and **expansion**. Replaces the hardcoded "insert the first planner" step. Adds the **planner-ownership invariant** (concurrent planners over disjoint regions) and the **continuation-planner** pattern. (v0.4 added dashboard + showcase; v0.3 derived graphs; v0.2 reactive scheduler + facts/intent split.)

---

## Scope

**In:** in-memory workspace, single serialized event loop, demand-driven streaming planners (concurrent, region-owned), reactive event-driven scheduler, parallel multi-graph execution, repair-by-replan, append-only event log + replay, live read-only dashboard, one showcase demo.

**Out (deferred):** `backward()` / compensation, side-effecting & irreversible tools, cooperative cancellation of side effects, durable/DB persistence, nested planners, predicate/conditional triggers in the scheduler, **the full planner *fleet* (bounded pool, triage dispatcher, specialized planner types) — see RFC-006**, distributed scheduling, human-in-the-loop, auth, retries, dashboard write-back.

**Load-bearing MVP assumptions:**
1. All tool nodes are **side-effect-free or idempotent**. "Cancel a node" = abandon + discard result; no revert. (What makes dropping `backward()` honest.)
2. **Conditions live inside nodes, not the scheduler.** Branching is buried in `forward()`; triggers match only on event-type + node-id. Predicate triggers → Conditional DAGs.

---

## Core objects

- **Workspace** — canonical state. N graphs + the event log. Mutated only by folding the log.
- **Graph** — a *derived* grouping of nodes, never written directly. Identity minted by the runtime; lifecycle (`GRAPH_CREATED`/`GRAPH_COMPLETE`) recorded as facts. The unit of **planner ownership** and **repair scope**.
- **Node** — the only executable primitive. Type, inputs, deps, immutable `graphId`, status. Arbitrary internal logic allowed (incl. conditionals).
- **Event log** — single append-only ordered stream of all events. Workspace, graph set, trigger map, ownership map, and dashboard view are all pure folds of it.

### Node contract (MVP — no `backward()`)
```
type NodeType = "Planner" | "Tool" | "Narrator"
status: PENDING -> RUNNING -> COMPLETE | FAILED | CANCELLED

async forward(ctx) -> result        // the only method nodes implement in MVP
// ctx exposes: inputs, dependency results, and (planner only) emit(mutation)
// conditional/branching logic, if any, lives HERE — opaque to the runtime
```
Tool/Narrator nodes are pure/read-only by contract. No `backward()`. A `CANCELLED` node's result is discarded.

---

## Graph membership rule (load-bearing)

Membership is decided **once, at `ADD_NODE` time, by parent presence** — never recomputed:
- `parent` present → node inherits the parent's `graphId` (O(1)), immutable.
- `parent` absent → runtime mints a new `graphId`, emits `GRAPH_CREATED`; node starts a new graph.

**Two distinct axes — never conflate:** *ownership/parent* (which graph a node belongs to) vs *data-dependency edges* (`deps[]`/`ADD_EDGE`, what a node waits on). A dependency edge **may cross graphs and does not merge them.**

---

## Planner lifecycle, ownership & dispatch

**A planner is just a node.** It runs only when scheduled, and only ever exists because something *demanded* planning. There is no standing planner.

### Ownership invariant (replaces "single planner at a time")
Concurrent planners are safe because the serializer gives atomicity and **ownership gives disjoint write-regions**:
1. **Write locality** — a planner emits `ADD_NODE`/`DELETE_NODE`/`UPDATE_NODE` only for nodes in graphs it owns.
2. **Read freedom** — a planner may add a dep edge from *any* node into a node it owns. Cross-graph reads never conflict.
3. **Ownership without transfer** — a graph is owned for its lifetime by the planner that rooted it. A continuation/expansion planner always **roots its own new graph**; it never writes into an existing one.
4. **Concurrency** — planners run concurrently iff they own disjoint graphs (given 1–3, always). No planner lock needed.

**Enforcement, not convention:** every intent mutation is tagged with the emitting planner's id; the serializer **rejects** (routes to repair) any write targeting a graph that planner doesn't own.

### Two ways a planner comes to exist
- **Self-scheduled continuation** — a running planner emits a *successor planner node* with `deps` on the leaves whose results it wants to react to. When those complete, normal dependency-readiness dispatches it; it reads `ctx.deps` and emits the next batch (which may root further work + another continuation). The planner "loop" is expressed as graph structure. No special trigger.
- **Demand-dispatched** — a `NEED_PLANNER` event causes the runtime to instantiate a planner scoped to a region (below).

### `NEED_PLANNER` — the universal planning-demand event
A single fact event unifies every planner spawn:
```
NEED_PLANNER {reason: BOOTSTRAP | REPAIR | EXPANSION, scopeHint}
```
- **BOOTSTRAP** — the **executor emits `NEED_PLANNER` when it finds an empty workspace** (nothing schedulable, no nodes). The dispatcher mints a fresh top-level graph and assigns a seed planner. *Bootstrap is no longer a special case — it's the same demand mechanism.*
- **REPAIR** — emitted on `NODE_FAILED`, scoped to the failed node's owned graph.
- **EXPANSION** — emitted when a region completes but the goal isn't met (optional; continuations usually cover this).

**Dispatch (MVP = "fleet of 1 / spawn-on-demand"):** the dispatcher consumes `NEED_PLANNER`, assigns a planner instance scoped to the region (`scopeHint`), which then owns that region. Dispatch is **mechanical** — it decides *who plans where*, never *what the plan is* (runtime stays dumb). Two rules even at MVP scale:
- **One owner per region ("one drone per site")** — a `NEED_PLANNER` for a region that already has a live owner is **coalesced to that owner**, never given to a second planner. (This is what keeps the ownership invariant intact under concurrent demand.)
- **Repair preempts expansion** — REPAIR demands are dispatched ahead of EXPANSION/BOOTSTRAP in the queue (broken regions are latency-sensitive; expansion isn't).

*Forward path:* the bounded pool, full triage dispatcher, and specialized planner types are **RFC-006: Planner Fleets** — this MVP only needs the demand event + the two dispatch rules.

---

## Event protocol — two disjoint vocabularies

One log, one serializer, two producers that never write the same event types.

**Intent mutations — emitted only by Planner nodes** (write-local to owned graphs):
```
ADD_NODE     {nodeId, parent?, type, inputs, deps[]}
UPDATE_NODE  {nodeId, fields}
DELETE_NODE  {nodeId}
ADD_EDGE     {from, to}
DELETE_EDGE  {from, to}
```

**Fact events — emitted only by the scheduler/executor/runtime:**
```
NEED_PLANNER   {reason, scopeHint}      // BOOTSTRAP (empty ws) | REPAIR | EXPANSION
GRAPH_CREATED  {graphId}
NODE_COMPLETE  {nodeId, result}
NODE_FAILED    {nodeId, error}
GRAPH_COMPLETE {graphId}
```

**Facts in, intent out, runtime stays dumb.** Mechanical exceptions: the repair cancel and planner dispatch — both decide *who/where*, never *what*.

---

## Reactive scheduler (single serialized event loop)

One event loop owns the log, applies events in total order. Pure log-projections: `graphs`, `owners` (graphId→plannerId), `remainingDeps`, `triggers` (eventKey = `(eventType, nodeId)`, no predicates).

```
on event E (serialized, appended to log, then notify() fan-out → Dashboard):

  workspace empty AND nothing schedulable:
      executor emits NEED_PLANNER{BOOTSTRAP}              // clean init

  case NEED_PLANNER{reason, scope}:
      if scope already owned: coalesce to owner; else
      dispatch a Planner scoped to scope (mint graph if needed); record owner
      (REPAIR demands jump the queue ahead of EXPANSION/BOOTSTRAP)

  case ADD_NODE n:
      reject if emitter doesn't own n's target graph        // write-locality guard
      n.graphId = n.parent ? graphOf(n.parent) : mint()+emit GRAPH_CREATED
      graphs[n.graphId].add(n); remainingDeps[n] = count(n.deps)
      register n under triggers for each dep's NODE_COMPLETE
      if remainingDeps[n] == 0: dispatch(n)

  case NODE_COMPLETE x:
      for d in triggers[(NODE_COMPLETE, x)]:
          if --remainingDeps[d] == 0: dispatch(d)
      if all nodes in graphs[x.graphId] terminal: emit GRAPH_COMPLETE
      notify Narrator + Dashboard

  case NODE_FAILED x:
      emit NEED_PLANNER{REPAIR, scope=graphOf(x)}           // repair = demand
      (see Repair); notify Narrator + Dashboard

dispatch(n): mark RUNNING, run forward() on async pool
on return: enqueue NODE_COMPLETE   |   on throw: enqueue NODE_FAILED
```

Scheduling is **workspace-wide** (bounded pool). A Planner's `emit()` feeds the same inbound queue, so its mutations apply — and dependents dispatch — *while it is still running*, possibly concurrently with other region-owning planners.

**Built-in triggers (MVP):** (1) dependency-readiness, (2) `NODE_FAILED → NEED_PLANNER{REPAIR}`, (3) empty-workspace `→ NEED_PLANNER{BOOTSTRAP}`, (4) `* → Narrator`, (5) `* → Dashboard`.

**Single event loop is load-bearing:** register-then-fire and dispatch-then-own are race-free only because one serializer totally orders all events. No locks.

---

## Repair (MVP — no compensation)

Triggered by `NODE_FAILED` → `NEED_PLANNER{REPAIR}`. Graph-level cancel is mechanical:
1. Runtime resolves the failed node's owned graph, marks every member node `CANCELLED` (batch facts; discarded — safe by assumption #1). Other planners' regions untouched (repair is owner-scoped).
2. Dispatcher assigns a replacement planner for that region (REPAIR jumps the queue).
3. It streams intent into the workspace (root replacement subgraph). Repair = *stop, discard, re-plan.*

---

## Live Dashboard (read-only)

The dashboard is **just another `*` subscriber on the event bus — a Narrator-class consumer** rendering to a browser. No dashboard-specific runtime logic.
- After the serializer applies+appends each event, a single in-order `notify(event)` hook (the one Narrator uses) feeds an **SSE endpoint** (`GET /events`) → streamed to browsers as `text/event-stream`. SSE not WebSocket: one-way + free auto-reconnect.
- On connect: replay log (or snapshot) then stream live → late joiners never desync. The browser **folds the same event stream the runtime does** → faithful projection, no separate state model.
- *Forward-compat:* if the log moves to Postgres, this hook maps 1:1 to `LISTEN/NOTIFY`.

**Browser view:** each graph a box; nodes colored by status (PENDING grey / RUNNING blue-pulse / COMPLETE green / FAILED red / CANCELLED struck-through); edges as arrows (cross-graph dashed). New nodes appear as the planner streams them; a `NEED_PLANNER` shows a planner being dispatched; repair strikes through a graph while a fresh one blooms. Side panel tails Narrator output + raw event log. Stack: static HTML + vanilla JS (or tiny D3/Cytoscape) + the SSE endpoint. No build step.

It directly visualizes the core claims (overlap, parallelism, demand-dispatch, repair) and doubles as the debugger.

---

## Showcase deliverable — Live Deep Research Agent

Chosen because it uses **only read-only/idempotent tools** (assumption #1, no `backward()`), maximally exercises every core claim *visually*, and ships a useful artifact.

1. User submits a question → empty workspace → executor emits `NEED_PLANNER{BOOTSTRAP}` → seed planner.
2. Seed planner fans out N **parallel sub-question graphs** (each parentless → its own owned graph): `web_search` → `fetch` → `extract` chains (idempotent reads). It also emits **continuation planners** depending on the leaves it wants to react to.
3. As results stream back, continuation planners run — **adding follow-up investigation as new owned subgraphs while earlier work still runs** (streaming overlap + concurrent planners, on screen).
4. A dead link → `NODE_FAILED` → `NEED_PLANNER{REPAIR}` → **live repair**: that sub-graph is cancelled and a replacement planner roots an alternative-source path (self-healing research, on screen).
5. A **Narrator** node streams a running "here's what I'm finding…" narrative.
6. A final **synthesis** node (cross-graph deps on the leaf findings) emits a **cited report**.

**Wow moment:** type a question, *watch a research tree bloom, branch, run in parallel, dispatch fresh planners, and heal itself in real time* — then get a cited report. **Backup** (if web access constrained): a read-only codebase auditor (parallel analysis fan-out → findings report).

---

## Acceptance tests (the spec is met iff all 11 pass)

1. **Streaming plan** — Planner streams `ADD_NODE`/`ADD_EDGE` into a workspace; events apply incrementally.
2. **Overlap (core claim)** — A tool node begins `forward()` **before its planner's `forward()` returns** (node start < planner completion).
3. **Reactive dispatch** — A node dispatches as a direct reaction to its last dep's `NODE_COMPLETE`, no full-workspace scan.
4. **Derived graphs** — Parentless `ADD_NODE` emits exactly one `GRAPH_CREATED`; child inherits, emits none; a cross-graph dep edge does not merge graphs.
5. **Bootstrap via demand** — An empty workspace causes the executor to emit `NEED_PLANNER{BOOTSTRAP}`, which dispatches the seed planner. No hardcoded first-planner insertion.
6. **Concurrent planners / ownership** — Two planners owning disjoint graphs run concurrently with overlapping RUNNING intervals; a write targeting a non-owned graph is rejected by the guard.
7. **One owner per region** — A second `NEED_PLANNER` for an already-owned region is coalesced to the existing owner, not given a rival planner.
8. **Parallelism** — Two independent graphs execute concurrently (overlapping RUNNING intervals).
9. **In-place repair** — `NODE_FAILED` → `NEED_PLANNER{REPAIR}`; runtime cancels only the failed owned graph, dispatches a replacement (jumping the queue), leaves other regions untouched.
10. **Replay** — Replay the log from empty; workspace state, graph set, ownership map, and trigger map are identical.
11. **Showcase end-to-end + dashboard** — Deep Research runs question → live tree → ≥1 visible repair → cited report, watched live on the dashboard (browser projection matches the runtime).

---

## Build notes

- **Thinnest stack:** in-memory workspace + log behind one event loop/actor; async executor pool; 3 node types; flat-file append-only log; SSE endpoint + static dashboard page. No DB, no build step. (Phase 2 = durable log + Postgres `LISTEN/NOTIFY`; RFC-006 = planner fleet.)
- **Determinism caveat:** runtime determinism = replaying the **event log** reproduces state (incl. dashboard). Planners (LLMs) are non-deterministic — the log of planner intent + runtime facts is the source of truth, **not** re-running planners. Completion ordering is itself recorded truth.
- **Projections are derived, never primary:** `graphs`, `owners`, `remainingDeps`, `triggers`, browser view all rebuild by folding the log.
- **Termination guard:** cap total events / `NEED_PLANNER` re-spawns per workspace to prevent infinite re-plan loops.

---

## Future work (out of MVP)

- **RFC-006: Planner Fleets** — bounded planner pool, full triage dispatcher (priority classes beyond repair>expansion), specialized planner types (repair / expansion / synthesis), one-owner-per-region coalescing at scale. The MVP's `NEED_PLANNER` + 2 dispatch rules are the seam this drops onto.
- Conditional DAGs (predicate triggers), nested planners, `backward()`/compensation for side-effecting tools, durable/distributed runtime, human-in-the-loop nodes.

---

*Validate items 2, 3, 5, and 9 first — streaming overlap, reactive dispatch, demand-bootstrap, and in-place repair are the architecture. Everything else is plumbing or hardening.*
