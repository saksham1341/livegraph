# Workspace Runtime — MVP Spec v0.4

**Goal:** Validate the core mechanism — a planner that *streams* mutations into a *live* workspace while execution runs concurrently, with in-place re-planning (repair) and deterministic replay — driven by a single **reactive event log**. Plus a **live dashboard** to watch it happen and **one showcase deliverable** to prove it's useful.

**The one claim this MVP exists to prove:** a node can begin executing *before the planner has finished planning*, and re-planning *patches the live graph* instead of rebuilding it. If that works, the architecture is validated.

**v0.4 change:** added a live web dashboard (event-stream fan-out → browser graph view) and a named showcase product (live Deep Research agent). (v0.3 derived graphs; v0.2 introduced the reactive scheduler + facts/intent split.)

---

## Scope

**In:** single in-memory workspace, single serialized event loop, streaming planner, reactive event-driven scheduler, parallel multi-graph execution, repair-by-replan, append-only event log + replay, **live read-only dashboard**, **one showcase demo**.

**Out (explicitly deferred):** `backward()` / compensation, side-effecting & irreversible tools, cooperative cancellation of side effects, durable/DB persistence, nested planners, predicate/conditional triggers in the scheduler, distributed scheduling, human-in-the-loop, auth, retries, dashboard write-back / controls.

**Load-bearing MVP assumptions:**
1. All tool nodes are **side-effect-free or idempotent** (reads, search, pure compute, LLM calls). "Cancel a node" = *abandon it and discard its result* — no revert. This is what makes dropping `backward()` honest.
2. **Conditions live inside nodes, not in the scheduler.** Branching/predicate logic is buried inside a node's `forward()` (opaque to the runtime). The scheduler matches triggers only on event-type + node-id. Predicate triggers deferred to Conditional DAGs.

---

## Core objects

- **Workspace** — canonical state. Holds N graphs + the event log. Mutated only by folding the log.
- **Graph** — a *derived* grouping of nodes, never written directly. Identity minted by the runtime; lifecycle (`GRAPH_CREATED`/`GRAPH_COMPLETE`) recorded as facts. Used for parallel scheduling and repair granularity.
- **Node** — the only executable primitive. Type, inputs, deps, immutable `graphId`, status. May contain arbitrary internal logic (including conditionals).
- **Event log** — single append-only ordered stream of all events. Workspace, graph set, trigger map, **and dashboard view** are all pure folds/projections of it.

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

## Graph membership rule (load-bearing — fix this exactly)

Membership is decided **once, at `ADD_NODE` time, by parent presence** — never recomputed:

- `parent` present → node inherits the parent's `graphId` (O(1) lookup), immutable thereafter.
- `parent` absent → runtime mints a new `graphId`, emits `GRAPH_CREATED`. This node starts a new graph (parallel, fire-and-forget).

**Two distinct axes — do not conflate:**
- *Ownership / parent* → which graph a node belongs to.
- *Data-dependency edges (`deps[]` / `ADD_EDGE`)* → what a node waits on.

A dependency edge **may cross graphs** and does **not** merge them. Membership is purely the parent axis, *not* connected-component over data edges.

---

## Event protocol — two disjoint vocabularies

One log, one serializer, **two producers that never write the same event types.**

**Intent mutations — emitted only by Planner nodes:**
```
ADD_NODE     {nodeId, parent?, type, inputs, deps[]}   // parent? decides graph membership
UPDATE_NODE  {nodeId, fields}
DELETE_NODE  {nodeId}
ADD_EDGE     {from, to}
DELETE_EDGE  {from, to}
```

**Fact events — emitted only by the scheduler/runtime:**
```
GRAPH_CREATED  {graphId}
NODE_COMPLETE  {nodeId, result}
NODE_FAILED    {nodeId, error}
GRAPH_COMPLETE {graphId}
```

**Facts in, intent out, runtime stays dumb.** (Sole exception: the mechanical repair cancel — voiding a failed attempt, not choosing new work.)

---

## Reactive scheduler (single serialized event loop)

One event loop owns the log and applies events in total order. Projections, all rebuilt purely from the log: `graphs`, `remainingDeps`, `triggers` (eventKey = `(eventType, nodeId)`, no predicates).

```
on event E (serialized, appended to log, then notify() fan-out — see Dashboard):

  case ADD_NODE n:
      n.graphId = n.parent ? graphOf(n.parent) : mint()+emit GRAPH_CREATED
      graphs[n.graphId].add(n); remainingDeps[n] = count(n.deps)
      register n under triggers for each dep's NODE_COMPLETE
      if remainingDeps[n] == 0: dispatch(n)

  case NODE_COMPLETE x:
      for d in triggers[(NODE_COMPLETE, x)]:
          if --remainingDeps[d] == 0: dispatch(d)
      if all nodes in graphs[x.graphId] terminal: emit GRAPH_COMPLETE
      notify Narrator + Dashboard subscribers

  case NODE_FAILED x:
      fire built-in repair trigger (see Repair)
      notify Narrator + Dashboard subscribers

dispatch(n): mark RUNNING, run forward() on async pool
on return: enqueue NODE_COMPLETE   |   on throw: enqueue NODE_FAILED
```

Scheduling is **workspace-wide** (bounded pool). A Planner's `emit()` feeds the same inbound queue, so its mutations apply — and dependents dispatch — *while the planner is still running*.

**Built-in triggers (MVP):** (1) dependency-readiness, (2) `NODE_FAILED → repair`, (3) `* → Narrator`, (4) `* → Dashboard`.

**Single event loop is load-bearing:** register-then-fire is race-free only because one serializer applies events in total order. No locks, no lost-wakeups.

---

## Repair (MVP — no compensation)

Triggered reactively by `NODE_FAILED`; graph-level cancel is mechanical runtime work:

1. Runtime resolves the failed node's planner graph, marks every member node `CANCELLED` (batch facts; results discarded — safe by assumption #1). Planner never enumerates nodes.
2. Runtime inserts a replacement **Planner** node (parentless → new graph) with current workspace as input.
3. It streams intent into the **existing** workspace. Repair = *stop, discard, re-plan.*

---

## Live Dashboard (read-only)

The dashboard is **just another `*` subscriber on the event bus — a Narrator-class consumer** that happens to render to a browser instead of text. The runtime gets no dashboard-specific logic; this reinforces the "everything is a reactive subscriber" model.

**Wiring (the "NOTIFY"):**
- After the serializer applies + appends each event, it calls a single in-order `notify(event)` fan-out hook (the same hook Narrator uses).
- A thin **SSE endpoint** (`GET /events`) subscribes to that hook and streams every event to connected browsers as `text/event-stream`. SSE not WebSocket: one-way is all we need, plus free auto-reconnect over plain HTTP.
- On connect, the server first replays the log from the start (or a snapshot), then streams live — so a late-joining browser is never out of sync. **The browser is a faithful projection** because it folds the *same* event stream the runtime does; no separate state model.
- *Forward-compat note:* if the log later moves to Postgres, this hook maps 1:1 onto `LISTEN/NOTIFY` — the dashboard contract doesn't change.

**Browser view:**
- Render each graph as a box; nodes as vertices colored by status (PENDING grey / RUNNING blue-pulse / COMPLETE green / FAILED red / CANCELLED struck-through), `deps[]`/edges as arrows (cross-graph edges dashed).
- New nodes appear *as the planner streams them*; a repair visibly cancels a whole graph (turns it struck-through) and a fresh graph blooms beside it.
- A side panel tails the Narrator output + the raw event log.

Stack: static HTML + a little vanilla JS (or a tiny D3/Cytoscape graph) + the SSE endpoint. No build step required.

**Why it earns its place:** it directly *visualizes the three core claims* — you literally watch a node go RUNNING before the planner finishes (overlap), independent graphs run side-by-side (parallelism), and a graph cancel-and-replace happen live (repair). It doubles as the demo and a debugging tool.

---

## Showcase deliverable — Live Deep Research Agent

The one product to build on the MVP. Chosen because it (a) uses **only read-only/idempotent tools** (respects assumption #1, no `backward()` needed), (b) maximally exercises every core claim *visually* on the dashboard, and (c) produces a genuinely useful artifact.

**Flow:**
1. User submits a question → seed **Planner** node.
2. Planner immediately fans out N **parallel sub-question graphs** (each parentless → its own graph), every one a `web_search` → `fetch` → `extract` chain (all idempotent reads).
3. As results stream back, the planner **adds follow-up investigation nodes while earlier ones still run** — the research tree grows live (streaming overlap, on screen).
4. A dead link / failed fetch raises `NODE_FAILED` → **live repair**: that sub-graph is cancelled and the planner spawns an alternative-source path beside it (self-healing research, on screen).
5. A **Narrator** node streams a running "here's what I'm finding…" narrative.
6. A final **synthesis** node (depends on the leaf findings, possibly cross-graph) emits a **cited report**.

**The wow moment:** the user types a question and *watches a research tree bloom, branch, run in parallel, and heal itself in real time on the dashboard* — then receives a cited report. It showcases the architecture's unique advantage (plan grows while work runs; failure reshapes the plan live) in a way a static plan-and-execute agent visibly cannot.

**Backup product if web access is constrained:** a **read-only codebase auditor** — fan out parallel analysis nodes across a repo (lint/pattern/dependency checks), synthesize a findings report. Same read-only profile; less dramatic repair, still a strong parallel-fan-out demo.

---

## Acceptance tests (the spec is met iff all 9 pass)

1. **Streaming plan** — Planner streams `ADD_NODE`/`ADD_EDGE` into an empty workspace; events apply incrementally.
2. **Overlap (core claim)** — A tool node begins `forward()` **before the planner's `forward()` returns** (assert: node start < planner completion).
3. **Reactive dispatch** — A node dispatches as a direct reaction to its last dependency's `NODE_COMPLETE`, no full-workspace scan.
4. **Derived graphs** — Parentless `ADD_NODE` emits exactly one `GRAPH_CREATED`; child emits none and inherits graphId; a cross-graph dep edge does not merge graphs.
5. **Parallelism** — Two independent graphs run concurrently (overlapping RUNNING intervals).
6. **In-place repair** — Force `NODE_FAILED`; runtime cancels the whole failed planner graph, inserts a replacement planner, leaves unaffected nodes untouched.
7. **Replay** — Replay the log from empty; workspace state, graph set, and trigger map are identical.
8. **Dashboard liveness** — A connected browser, fed only the SSE stream, renders a node transitioning to RUNNING *before* the planner node reaches COMPLETE, and renders a graph cancel+replace during repair — i.e. the browser projection matches the runtime's.
9. **Showcase end-to-end** — The Deep Research demo runs from question → live tree → at least one visible repair → a final cited report, watched live on the dashboard.

---

## Build notes

- **Thinnest stack:** in-memory workspace + log behind one event loop/actor; async executor pool; 3 node types; flat-file append-only log; SSE endpoint + static dashboard page. No DB, no build step (phase 2 = durable log + Postgres `LISTEN/NOTIFY`).
- **Determinism caveat:** runtime determinism = replaying the **event log** reproduces state (incl. the dashboard view). Planners (LLMs) are not deterministic — the log of planner intent + scheduler facts is the source of truth, **not** re-running planners. Completion ordering is itself recorded truth.
- **Projections are derived, never primary:** `graphs`, `remainingDeps`, `triggers`, and the browser view all rebuild purely by folding the log.
- **Termination guard:** cap total events / planner re-spawns per workspace to prevent infinite re-plan loops.

---

*Validate items 2, 3, and 6 first (streaming overlap, reactive dispatch, in-place repair = the architecture). Then 8 + 9 turn it into something you can watch and show off.*
