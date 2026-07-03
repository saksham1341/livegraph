# Workspace Runtime — MVP Specification (SSOT)

> **Single source of truth.** This is the canonical, converged MVP spec. It supersedes the working drafts `MVP_Spec_v0_1.md … v0_9.md` (kept only for history). Implementation plan: `docs/superpowers/plans/2026-06-27-workspace-runtime-core.md`.

## 0. What this is

A runtime for AI-agent execution that replaces "build a static graph, then run it" with a **live, mutable workspace**. Planners *stream* graph mutations into the workspace while execution runs concurrently; re-planning (repair) *patches the live graph* instead of rebuilding it; and the whole thing is an event-sourced log that replays deterministically.

**The one claim the MVP exists to prove:** a node can begin executing *before the planner has finished planning*, and re-planning patches the live graph in place. If that works, the architecture is validated.

**The mechanism in one paragraph.** A single serialized event loop is the *serializer*: it pulls events off an inbox in total order, folds each into the workspace (a pure projection of an append-only event log), notifies subscribers, then *reacts* (dispatches ready nodes, dispatches planners on demand, runs repair). Two disjoint event vocabularies: **intent** (only planners emit, and *only* `ADD_NODE`) and **facts** (only the runtime emits — completions, failures, cancellations, graph lifecycle, `NEED_PLANNER`). `apply()` is pure and replayable; `react()` runs only live and produces new events.

---

## 1. Foundational principles

1. **The workspace is the canonical execution object.** It holds N graphs and the event log. All state is a pure fold of the log.
2. **Nodes are the only executable primitive.** Planner, Tool, Narrator, and ExpansionPoint are all node implementations. The runtime has no per-type special logic beyond dispatching `forward()`.
3. **Facts in, intent out, runtime stays dumb.** Planners emit *intent*; the runtime emits *facts*. The runtime never decides *what* to plan — only *who plans where* and *when a node runs*.
4. **One serializer.** A single event loop applies every event in total order. This is what makes the reactive model race-free without locks.
5. **Determinism by replay, not by re-execution.** Replaying the event log reproduces state exactly. Planners are LLM-driven, non-deterministic, and **not resumable** — the log of their *emitted events* is the source of truth, never a re-run of the planner.

### Load-bearing assumptions (MVP)

- **A1 — Idempotent tools.** All Tool nodes are side-effect-free or idempotent. "Cancel a node" = abandon it and discard its result; no `backward()`/compensation. (This is what lets the MVP omit compensation honestly.)
- **A2 — Conditions live inside nodes.** Any branching/predicate logic is buried inside a node's `forward()`, opaque to the runtime. The scheduler matches triggers only on event-type + node-id — no predicate triggers.
- **A3 — Planners are not resumable.** Replay reconstructs state from emitted events, never by re-running a planner.
- **A4 — Bounded batches, gated depth.** A planner emits a *bounded* batch and expresses depth by placing **ExpansionPoints** (which fire only on upstream success), rather than generating a deep tree inline. This is a pure authoring convention (zero new runtime machinery) and is what keeps repair cheap.

---

## 2. The three edge-roles, and the two axes

Three independent relationships, each governing exactly one thing — never conflated:

| Relationship | Defined by | Governs |
|---|---|---|
| **Membership** | `parent` (set at `ADD_NODE`) | which graph a node belongs to; ownership |
| **Readiness** | `deps[]` | when a node may dispatch |
| **Repair reachability** | `deps[]`, followed *downstream* | what a failure invalidates (the cone) |

`deps` do double duty (readiness + repair reachability); `parent` is **purely** membership. All three edge-roles are *derived* from each node's `parent`/`deps` fields — there is no edge event. Consequently a cross-graph dep edge **does not merge graphs** yet **does** define repair scope.

Two ownership/repair axes are likewise kept distinct:

| Axis | Unit | Governs |
|---|---|---|
| **Ownership / write** | **Graph** | who may emit intent into it; parallelism |
| **Cancellation / repair** | **Node** | what a failure invalidates and re-plans |

They split cleanly because **cancellation is a runtime fact, not a planner write** — so it is node-precise and crosses graph boundaries freely; only *re-creation* (intent) obeys write-locality, and a repair planner re-creates into its own fresh graph.

---

## 3. Core objects

- **Workspace** — canonical state: graphs + the append-only event log. Mutated only by folding the log.
- **Graph** — a parent-rooted tree of nodes; the unit of **ownership, write-locality, and parallelism**. Derived (never written directly); lifecycle (`GRAPH_CREATED`/`GRAPH_COMPLETE`) recorded as facts. May legitimately contain `CANCELLED` "holes" after a node-level repair; `GRAPH_COMPLETE`s when all its nodes are terminal.
- **Region** — a planner's *dispatch scope*: one-or-more graphs. BOOTSTRAP/EXPANSION → one fresh graph; REPAIR → the repair planner roots a fresh graph for the cone.
- **Node** — the only executable primitive; the unit of **cancellation and repair**. Carries type, inputs, `deps[]`, immutable `graphId`, `ownerId` (creating planner), status.
- **Event log** — a single append-only ordered stream. Workspace, graphs, ownership, `revDeps`, trigger map, and any dashboard view are all pure folds of it.

### Node types & contract

```
NodeType = Planner | Tool | Narrator | ExpansionPoint
Status:  PENDING -> RUNNING -> COMPLETE | FAILED | CANCELLED

async forward(ctx) -> result        # the only method a node implements
# ctx: inputs, dependency results, and (planners only) emit()
# branching/conditional logic, if any, lives HERE — opaque to the runtime
```

- **Tool / Narrator** — pure / read-only; only produce results.
- **Planner** — emits *intent* via `ctx.emit()`, write-local to graphs it owns.
- **ExpansionPoint** — a sentinel with a no-op `forward()`. On its completion the **runtime** emits `NEED_PLANNER{EXPANSION}` (the node itself emits nothing — symmetric with `NODE_FAILED → REPAIR`).

A `CANCELLED` node's result is discarded.

---

## 4. Event protocol — two disjoint vocabularies

One log, one serializer, two producers that never write the same event types.

**Intent — only Planner nodes emit, and *only* `ADD_NODE`** (write-local to owned graphs):
```
ADD_NODE     {node_id, parent?, node_type, inputs, deps[], graph_id, emitter}
```
The planner's entire language is a single event. Removal and mutation are never the
planner's job — cancellation is a runtime *fact* (cone-cancellation on failure) and
repair/expansion are purely additive (fresh nodes reusing survivors), so a planner
only ever *adds*. Edges are *derived* from `parent`/`deps`; there is no edge event.
The runtime enforces this: any emitter-tagged event that isn't `ADD_NODE` is rejected.
(`UPDATE_NODE` exists but is a runtime *status transition* — listed under facts — not
planner intent.)

**Fact events — only the scheduler / executor / runtime:**
```
NEED_PLANNER   {reason, scope_hint}   # BOOTSTRAP (empty ws) | REPAIR (cone of NODE_FAILED) | EXPANSION (ExpansionPoint complete)
GRAPH_CREATED  {graph_id, owner}
NODE_COMPLETE  {node_id, result}
NODE_FAILED    {node_id, error}
NODE_CANCELLED {node_id}
GRAPH_COMPLETE {graph_id}
```

Nodes never emit events — they produce results; the runtime derives facts and demands from outcomes.

---

## 5. Graph identity, ownership & write-locality

**Graph identity (membership).** At `ADD_NODE`: `graph_id = parent ? graph_of(parent) : mint() + emit GRAPH_CREATED`. Immutable. A graph = the set of nodes sharing a `graph_id` (a parent-rooted tree).

**Ownership.**
- `owner(graph)` = the planner whose emit created the graph's **root** node. Immutable — **no transfer**. A planner may own several graphs (e.g. a seed planner roots one per sub-question).
- `live(graph)` = its owner is currently RUNNING; otherwise **dormant**. A planner completing flips all its graphs to dormant; a dormant region is freely re-dispatchable.

**Write-locality (enforced).** Every intent mutation is tagged with the emitting planner's id; the serializer **rejects** any write whose target graph is owned by a different planner. Reads (dep edges into a planner's own nodes from any node, any graph) are unrestricted.

**Concurrency invariant.** Concurrent planners are safe because the serializer gives atomicity and ownership gives disjoint write-regions. Planners run concurrently iff they own disjoint graphs — which, given write-locality + no-transfer, they always do. No planner lock.

---

## 6. Planner lifecycle & dispatch

**A planner is just a node.** There is no standing planner; one exists only because something *demanded* planning. Every planner spawn routes through a single event, `NEED_PLANNER`, into the dispatcher.

**Two ways a planner comes to exist:**
- **Self-scheduled continuation** — a running planner places an **ExpansionPoint** on the leaves whose results should drive the next layer. When those complete, the ExpansionPoint completes and the runtime emits `NEED_PLANNER{EXPANSION}`. Depth is thus expressed as graph structure, gated on upstream success.
- **Demand-dispatched** — `NEED_PLANNER` for BOOTSTRAP or REPAIR.

**`NEED_PLANNER` reasons and scope:**
- **BOOTSTRAP** — the **executor emits it when it finds an empty workspace**; the dispatcher mints a fresh top-level graph + seed planner. (Bootstrap is not special-cased — it is the same demand mechanism.)
- **REPAIR** — emitted by the runtime on `NODE_FAILED`, scoped to the node-level cone (§7).
- **EXPANSION** — emitted by the runtime on ExpansionPoint completion; scope = a fresh subgraph, with the watched leaves in `scope_hint`.

**Dispatch (MVP = spawn-on-demand). Mechanical — decides who/where, never what:**
- **One owner per region** — a demand for a region with a **live** owner is *queued against that owner* and fires when it releases; never a rival.
- **Cone coalescing** — overlapping repair cones merge into one demand.
- **Repair preempts expansion** — dispatch-queue priority only, and only bites under bounded capacity (a fleet, out of MVP). It never interrupts, pauses, or stacks a running planner.

**The full planner *fleet* (bounded pool, triage classes, specialized planner types) is out of MVP — see RFC-006.** The MVP's `NEED_PLANNER` + ExpansionPoint + these dispatch rules are the seam it drops onto.

---

## 7. Repair — node-level cone

**Cancellation is a runtime fact, not a planner write** → it is node-precise and crosses graph boundaries freely. So the repair scope is the **node-level downstream cone**, not a whole graph:

```
compute_cone(f):                # f = the failed node
    cone = {f}
    frontier = consumers(f)     # reverse dep-edge traversal (downstream), node-level
    while frontier:
        n = pop; if n in cone: continue
        cone.add(n); frontier += consumers(n)
    return cone                 # a SET of NODES (may span graphs)
```

**Excluded by construction:** f's upstream (completed → reused), independent siblings in f's own graph (not downstream → keep running, reused), and all unrelated graphs.

**Repair flow:**
```
on NODE_FAILED(f):
    cone = compute_cone(f)
    merge with any overlapping in-flight/queued repair cone         # coalescing
    if owner(graph_of(f)) is LIVE:
        queue REPAIR until that owner releases (so f's downstream intent is complete)
        # independent siblings keep dispatching/completing during the wait
    else:
        cancel exactly the cone nodes (NODE_CANCELLED facts, across graphs)
        dispatch ONE repair planner into a FRESH graph
        # it reads the workspace, REUSES surviving upstream/independent results,
        # and re-plans the invalidated cone, wiring cross-graph read-deps to survivors
```

**Degenerate case:** f has no consumers → cone = {f} → just f is re-planned.

**Why this wastes ~nothing.** The downstream cone is *gated*: every downstream node depends (transitively) on f's `NODE_COMPLETE`, which never arrives → none can dispatch, and downstream expansion planners are never even spawned (their ExpansionPoints never fire). So there is no big downstream computation in flight to waste; the only thing "waited on" is f's own bounded owning batch (A4). Therefore **cone quarantine and cooperative abort are unnecessary and out of MVP.**

**Repair granularity** is a consequence of node-level scope + graph structure the planner chose, not a separate mechanism. Independent work in separate graphs is never touched; a coarse chain-in-one-graph re-runs a bit more (safe by A1).

---

## 8. Reactive scheduler (single serialized event loop)

One event loop owns the log and applies events in total order. Pure log-projections: `graphs`, `owners` (graph → {planner, live}), `rev_deps` (node-level consumer index), `remaining_deps`, `triggers` (eventKey = `(event_type, node_id)`, no predicates), `pending_demands`, `pending_repairs`.

```
on event E (serialized → apply → append → notify → react):

  workspace empty AND nothing schedulable:
      executor emits NEED_PLANNER{BOOTSTRAP}

  NEED_PLANNER{reason, scope}:
      if scope has a LIVE owner: queue against region
      else: dispatch a planner scoped to scope (mint graph(s) as needed); mark owner live
            (REPAIR jumps the queue)

  ADD_NODE n:
      reject if emitter doesn't own n's target graph              # write-locality guard
      resolve n.graph_id (parent → inherit; else mint + GRAPH_CREATED); index deps in rev_deps
      register triggers; if remaining_deps[n] == 0: dispatch(n)

  NODE_COMPLETE x:
      for d in triggers[(NODE_COMPLETE, x)]: if --remaining_deps[d] == 0: dispatch(d)
      if x is ExpansionPoint: emit NEED_PLANNER{EXPANSION}
      if x is Planner: mark its graphs dormant; drain queued demands/repairs
      if all nodes in graph_of(x) terminal: emit GRAPH_COMPLETE

  NODE_FAILED x:
      cone = compute_cone(x); coalesce; queue-if-live-owner else cancel cone + emit NEED_PLANNER{REPAIR}

dispatch(n): mark RUNNING; run forward() on the async executor pool
on return: enqueue NODE_COMPLETE   |   on throw: enqueue NODE_FAILED
```

Scheduling is **workspace-wide**: ready nodes across all graphs run concurrently (bounded pool). A planner's `emit()` feeds the same inbound queue → its mutations apply and dependents dispatch *while it is still running*, concurrently with other region-owning planners.

**Built-in triggers:** (1) dependency-readiness; (2) `NODE_FAILED → NEED_PLANNER{REPAIR}`; (3) `ExpansionPoint complete → NEED_PLANNER{EXPANSION}`; (4) empty-workspace `→ NEED_PLANNER{BOOTSTRAP}`; (5) `* → Narrator`; (6) `* → Dashboard`.

**Determinism split:** `apply()` is pure and replayable (folds the log, mints nothing from wall-clock/RNG). `react()` runs only live and produces new events/effects; all id minting for new events happens in the loop, live only. Replay = fold the log via `apply()` only. A **termination guard** caps total events / `NEED_PLANNER` re-spawns to prevent infinite re-plan loops.

---

## 9. Live dashboard (read-only)

The dashboard is **just another `*` subscriber on the event bus — a Narrator-class consumer** rendering to a browser; the runtime has no dashboard-specific logic.

- The serializer's in-order `notify(event)` hook feeds an **SSE endpoint** (`GET /events`, `text/event-stream`; one-way + free auto-reconnect). It maps 1:1 onto Postgres `LISTEN/NOTIFY` if the log later moves to a database.
- On connect: replay the log (or a snapshot), then stream live → late joiners never desync. The browser **folds the same event stream** the runtime does → a faithful projection with no separate state model.
- **View:** graphs as boxes; nodes colored by status (PENDING grey / RUNNING blue-pulse / COMPLETE green / FAILED red / CANCELLED struck-through); dep edges as arrows (cross-graph dashed); ExpansionPoints distinct; a repair **strikes through only the invalidated downstream cone** (independents stay green) while a fresh repair graph blooms wired back to survivors. Side panel tails the Narrator + raw event log.
- Stack: static HTML + vanilla JS (or a tiny D3/Cytoscape graph) + the SSE endpoint. No build step.

---

## 10. Showcase deliverable — Live Deep Research Agent

Chosen because it uses **only read-only/idempotent tools** (A1, no `backward()`), exercises every core claim visually, and ships a genuinely useful artifact. The planner follows the **bounded-batch + gated-depth** principle (A4).

1. Question → empty workspace → `NEED_PLANNER{BOOTSTRAP}` → seed planner.
2. Seed planner emits a **bounded** fan-out of N sub-question graphs (`web_search → fetch → extract`, each its own owned graph) and places **ExpansionPoints** on the leaves.
3. Results land → ExpansionPoints fire → `NEED_PLANNER{EXPANSION}` → expansion planners root **new owned subgraphs** of follow-up work *while earlier work still runs* (streaming overlap + concurrent planners, on screen).
4. A dead link → `NODE_FAILED` → node-level cone = `{fetch, extract, downstream follow-ups}`; the completed `search` and every *other* chain are **untouched and reused** → repair re-plans only the broken sub-path from the surviving `search` result (self-healing, on screen).
5. A **Narrator** node streams a running "here's what I'm finding…" narrative.
6. A final **synthesis** node (cross-graph deps on the findings) emits a **cited report**.

**Wow moment:** type a question, *watch a research tree bloom, branch, run in parallel, and surgically heal just the broken sub-path in real time* — then receive a cited report. **Backup** (if web access is constrained): a read-only codebase auditor (parallel analysis fan-out → findings report).

---

## 11. Acceptance tests (the MVP is met iff all pass)

1. **Streaming plan** — a planner streams `ADD_NODE`s; each is emitted the moment its refs resolve (buffered otherwise), so execution overlaps planning.
2. **Overlap (core)** — a tool node begins `forward()` *before* its planner's `forward()` returns.
3. **Reactive dispatch** — a node dispatches as a direct reaction to its last dep's `NODE_COMPLETE`, with no full-workspace scan.
4. **Derived graphs** — parentless `ADD_NODE` → one `GRAPH_CREATED`; a child inherits its graph; a cross-graph dep edge does not merge graphs.
5. **Bootstrap via demand** — an empty workspace makes the executor emit `NEED_PLANNER{BOOTSTRAP}` → seed planner; no hardcoded first-planner insertion.
6. **Expansion via sentinel** — an ExpansionPoint completing makes the *runtime* emit `NEED_PLANNER{EXPANSION}`; the node itself emits nothing.
7. **Concurrent planners / ownership guard** — two planners owning disjoint graphs run concurrently; a write to a non-owned graph is rejected.
8. **One owner per region** — a demand for a live-owned region is queued against the owner and dispatches only after it goes dormant.
9. **Repair during active expansion** — a `NODE_FAILED` in a live-owned graph does not spawn a rival or interrupt; repair runs after the owner releases.
10. **Node-level cone** — a failure cancels exactly `{f} ∪ transitive downstream consumers`, spanning graphs as needed.
11. **Independent siblings survive** — a node in the *same graph* as f but not downstream keeps dispatching, completes, and its result is reused by repair.
12. **Upstream reuse** — f's completed upstream (even in the same graph) is not cancelled and is reused.
13. **Cone degenerate** — a failure with no downstream consumers → cone = `{f}`.
14. **Downstream gating** — after a `NODE_FAILED`, no cone node ever dispatches (its dep never completes).
15. **Cone coalescing** — two failures with overlapping cones merge into one repair planner.
16. **Replay** — replaying the log from empty reproduces workspace state, graph set, ownership map, and trigger map identically.
17. **Showcase + dashboard** — Deep Research runs question → live tree → ≥1 surgical sub-path repair (rest untouched) → cited report, watched live (browser projection matches runtime).

**Validate 2, 3, 5, 10, 11 first** — streaming overlap, reactive dispatch, demand-bootstrap, node-level cone, and independent-sibling survival *are* the architecture. Everything else is plumbing or hardening.

---

## 12. Build notes

- **Stack:** Python 3.11+, asyncio, stdlib-only runtime; `pytest` + `pytest-asyncio`. The single asyncio loop is the serializer; asyncio tasks are the executor pool; a stub `ScriptedPlanner` makes the whole core testable without an LLM.
- **Thinnest core:** in-memory workspace + log behind one event loop; async executor pool; 4 node types; `rev_deps` node-level consumer index; flat-file append-only log. Phase 2 = durable log + Postgres `LISTEN/NOTIFY`; RFC-006 = planner fleet.
- **Determinism:** replay the event log to reproduce state; never re-run planners. Completion ordering is itself recorded truth.
- **Projections are derived, never primary:** every projection rebuilds by folding the log.

---

## 13. Delivery scope

- **Plan 1 — Core runtime** (`docs/superpowers/plans/2026-06-27-workspace-runtime-core.md`): events, workspace fold, node-level cone, executor, serialized loop, readiness dispatch, `NEED_PLANNER`/bootstrap/ownership, ExpansionPoint, cone repair, replay. Covers acceptance tests 1–16 on stub planners/tools (no LLM/network/browser).
- **Plan 2 — LLM planner** (follow-on): replace `ScriptedPlanner` with an Anthropic-SDK `Planner` node that streams a bounded batch of intent given a goal + workspace view; deterministic tests via a stubbed client.
- **Plan 3 — Dashboard** (follow-on): Starlette + uvicorn SSE endpoint + static browser page folding the same event stream. Covers dashboard-liveness.
- **Plan 4 — Deep Research showcase** (follow-on): idempotent `web_search`/`fetch`/`extract` tools + research planner prompt + entrypoint. Covers acceptance test 17.

---

## 14. Explicitly out of MVP

`backward()`/compensation; side-effecting/irreversible tools; cone quarantine; cooperative planner abort; live self-repair (feed `NODE_FAILED` to the live owning planner so it adapts in-flight); partial (sub-graph) repair; logical-dep reconnection; **planner fleets (RFC-006)**; durable/distributed runtime; nested planners; conditional DAGs (predicate triggers); human-in-the-loop nodes; auth; retries; dashboard write-back.

### Future work (named)

- **RFC-006: Planner Fleets** — bounded pool, triage classes, specialized planner types, cooperative abort, immediate-dispatch repair (no owner wait), logical-dep reconnection.
- **Live self-repair** — event-consuming planners that adapt to failures in-flight without a cancel-replan cycle.
- **Conditional DAGs**, nested planners, `backward()`/compensation, durable/distributed runtime, human-in-the-loop nodes.
