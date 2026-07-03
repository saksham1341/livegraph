# Workspace Runtime — MVP Spec v0.6

**Goal:** Validate the core mechanism — a planner that *streams* mutations into a *live* workspace while execution runs concurrently, with in-place re-planning (repair) and deterministic replay — driven by a single **reactive event log**. Plus a **live dashboard** to watch it and **one showcase deliverable** to prove it's useful.

**The one claim this MVP exists to prove:** a node can begin executing *before the planner has finished planning*, and re-planning *patches the live graph* instead of rebuilding it.

**v0.6 change:** all planner spawns now route through the dispatcher via `NEED_PLANNER` — continuation/expansion uses an **ExpansionPoint sentinel node** (placed by a planner; the *runtime* emits `NEED_PLANNER{EXPANSION}` on its completion — nodes still never emit). Ownership lifetime is defined as **live-owner vs dormant**. "Repair preempts expansion" is defined as **dispatch-queue priority + same-region supersession — never stop-and-resume**, and the **repair-during-active-expansion** case is resolved by *queue-against-owner-until-release*. (v0.5 added `NEED_PLANNER` demand dispatch + ownership invariant; v0.4 dashboard+showcase; v0.3 derived graphs; v0.2 reactive scheduler + facts/intent.)

---

## Scope

**In:** in-memory workspace, single serialized event loop, demand-driven streaming planners (concurrent, region-owned), reactive event-driven scheduler, parallel multi-graph execution, repair-by-replan, append-only event log + replay, live read-only dashboard, one showcase demo.

**Out (deferred):** `backward()` / compensation, side-effecting & irreversible tools, **forced/cooperative planner abort & partial repair (preserve-curated-expansions)**, durable/DB persistence, nested planners, predicate/conditional triggers, **the full planner *fleet* (bounded pool, triage classes, specialized types) — RFC-006**, distributed scheduling, human-in-the-loop, auth, retries, dashboard write-back.

**Load-bearing MVP assumptions:**
1. All tool nodes are **side-effect-free or idempotent**. "Cancel a node" = abandon + discard result; no revert.
2. **Conditions live inside nodes, not the scheduler.** Branching is buried in `forward()`; triggers match only on event-type + node-id.
3. **Planners are not resumable.** Replay reconstructs state from a planner's *emitted events*, never by re-running the planner. (This is why suspend/resume planner stacks are not a thing — see Repair-during-expansion.)

---

## Core objects

- **Workspace** — canonical state. N graphs + the event log. Mutated only by folding the log.
- **Graph** — a *derived* grouping of nodes, never written directly. Lifecycle (`GRAPH_CREATED`/`GRAPH_COMPLETE`) recorded as facts. The unit of **planner ownership** and **repair scope**.
- **Node** — the only executable primitive. Type, inputs, deps, immutable `graphId`, status.
- **Event log** — single append-only ordered stream. Workspace, graph set, trigger map, ownership map, dashboard view = pure folds of it.

### Node types & contract (MVP — no `backward()`)
```
type NodeType = "Planner" | "Tool" | "Narrator" | "ExpansionPoint"
status: PENDING -> RUNNING -> COMPLETE | FAILED | CANCELLED

async forward(ctx) -> result        // the only method nodes implement
// branching/conditional logic, if any, lives HERE — opaque to the runtime
```
- **Tool / Narrator** — pure/read-only; only produce results.
- **Planner** — emits *intent* via `ctx.emit()`, write-local to graphs it owns.
- **ExpansionPoint** — a **sentinel**: a no-op node a planner places (`deps`=the leaves it wants to react to). It has no real `forward()`; when its deps satisfy and it completes, **the runtime** emits `NEED_PLANNER{EXPANSION, scope}`. It is the planner's way of saying "re-plan here once these results land," routed through the dispatcher. *The node does not emit the event — the runtime does, on the node's completion (symmetric with `NODE_FAILED → REPAIR`).*

A `CANCELLED` node's result is discarded.

---

## Graph membership rule (load-bearing)

Decided **once at `ADD_NODE` time, by parent presence**, never recomputed:
- `parent` present → inherit parent's `graphId` (O(1)), immutable.
- `parent` absent → mint a new `graphId`, emit `GRAPH_CREATED`; starts a new graph.

**Two axes, never conflated:** *ownership/parent* (which graph a node is in) vs *data-dependency edges* (`deps[]`/`ADD_EDGE`, what it waits on). A dependency edge **may cross graphs and does not merge them.**

---

## Planner lifecycle, ownership & dispatch

**A planner is just a node.** No standing planner; one exists only because something *demanded* planning.

### Ownership invariant
Concurrent planners are safe because the serializer gives atomicity and ownership gives disjoint write-regions:
1. **Write locality** — a planner emits `ADD_NODE`/`UPDATE_NODE`/`DELETE_NODE` only for nodes in graphs it owns.
2. **Read freedom** — it may add a dep edge from *any* node into a node it owns. Cross-graph reads never conflict.
3. **Ownership without transfer** — a graph is rooted-and-owned by one planner; continuation/expansion/repair planners always **root their own new graph**, never write an existing one.
4. **Concurrency** — planners run concurrently iff they own disjoint graphs (given 1–3, always). No planner lock.

**Enforcement:** every intent mutation is tagged with the emitting planner's id; the serializer **rejects** any write targeting a non-owned graph.

### Ownership lifetime — live vs dormant (new in v0.6)
- A region's **owner** = the **currently-RUNNING** planner writing it.
- When that planner **completes**, the region becomes **dormant** (no live owner) → freely re-dispatchable.
- A demand for a **dormant** region → dispatch a **fresh** planner.
- A demand for a **live-owned** region → **queued against the owner**; it becomes dispatchable the moment the owner releases (completes). Never spawn a rival to a live owner.

### How a planner comes to exist — one path: `NEED_PLANNER`
```
NEED_PLANNER {reason: BOOTSTRAP | REPAIR | EXPANSION, scopeHint}
```
- **BOOTSTRAP** — the **executor emits `NEED_PLANNER` on an empty workspace**; dispatcher mints a top-level graph + seed planner. (Bootstrap is not special-cased.)
- **REPAIR** — emitted by the runtime on `NODE_FAILED`, scoped to the failed node's graph.
- **EXPANSION** — emitted by the runtime when an **ExpansionPoint** sentinel completes, scoped to a new subgraph linked (by deps) to the leaves it watched.

*(Continuation is no longer a directly-emitted planner node — it routes through an ExpansionPoint so every planner spawn flows through the dispatcher: gets coalescing, priority, and fleet-readiness.)*

### Dispatch (MVP = spawn-on-demand; bounded pool = RFC-006)
The dispatcher consumes `NEED_PLANNER`, assigns a planner scoped to the region, which then owns it. Dispatch is **mechanical** — decides *who plans where*, never *what* (runtime stays dumb). Rules:
- **One owner per region ("one drone per site")** — a demand for a live-owned region is **queued against that owner** (fires on release), never given a rival.
- **Repair preempts expansion** — **dispatch-queue priority only**: when a planner slot frees (under bounded capacity), pull REPAIR demands ahead of EXPANSION/BOOTSTRAP. **It never interrupts, pauses, or stacks a running planner.** With MVP's unbounded spawn there is no slot contention, so this is effectively queue-ordering that only bites under RFC-006's bounded pool.

### Repair arriving for a region under active expansion (the hard case — resolved)
P_exp owns region A and is RUNNING when a node in A fails:
1. `NODE_FAILED` → `NEED_PLANNER{REPAIR, scope=A}`. A has a **live owner** → the REPAIR is **queued against A** (no rival, no interruption).
2. P_exp finishes its batch and **completes** → A goes **dormant**. (Expansion nodes hanging off the failed node just sit PENDING — never schedulable, harmless.)
3. The queued REPAIR dispatches → repair planner P_rep scoped to A; runtime cancels all of A.
4. P_rep receives the **current workspace as input** — which already contains the intent of the cancelled expansion nodes — so it **re-emits the still-valid expansion work** plus an alternative path around the failure, into a new region A′.

**No stop-and-resume, no suspend/resume stack** (planners aren't resumable — assumption #3). Preserving healthy expansions needs **no tagging channel**: the repair planner reads them from the workspace and re-plans. *Costs:* a little wasted work (P_exp emits nodes repair then cancels — self-cleaning) and repair latency (waits for P_exp to release). If latency ever matters: *cooperative* abort (planner checks an abort flag between emits) — RFC-006, not MVP.

---

## Event protocol — two disjoint vocabularies

One log, one serializer, two producers that never write the same event types.

**Intent mutations — only Planner nodes** (write-local to owned graphs):
```
ADD_NODE     {nodeId, parent?, type, inputs, deps[]}
UPDATE_NODE  {nodeId, fields}
DELETE_NODE  {nodeId}
ADD_EDGE     {from, to}
DELETE_EDGE  {from, to}
```

**Fact events — only the scheduler/executor/runtime:**
```
NEED_PLANNER   {reason, scopeHint}    // BOOTSTRAP(empty ws) | REPAIR(NODE_FAILED) | EXPANSION(ExpansionPoint complete)
GRAPH_CREATED  {graphId}
NODE_COMPLETE  {nodeId, result}
NODE_FAILED    {nodeId, error}
GRAPH_COMPLETE {graphId}
```
**Facts in, intent out, runtime stays dumb.** Nodes (incl. ExpansionPoint) never emit events — they produce results; the runtime derives demands from outcomes.

---

## Reactive scheduler (single serialized event loop)

One loop owns the log, applies events in total order. Pure projections: `graphs`, `owners` (graphId→{plannerId, live?}), `remainingDeps`, `triggers` (eventKey=`(eventType,nodeId)`, no predicates), `pendingDemands` (queued per region).

```
on event E (serialized, appended, then notify() → Dashboard):

  workspace empty AND nothing schedulable:
      executor emits NEED_PLANNER{BOOTSTRAP}

  case NEED_PLANNER{reason, scope}:
      if scope has a LIVE owner: queue demand against that region   // one-owner-per-region
      else: dispatch a planner scoped to scope (mint graph if needed); mark owner live
            (REPAIR demands jump the queue ahead of EXPANSION/BOOTSTRAP)

  case ADD_NODE n:
      reject if emitter doesn't own n's target graph                // write-locality guard
      n.graphId = n.parent ? graphOf(n.parent) : mint()+emit GRAPH_CREATED
      graphs[n.graphId].add(n); remainingDeps[n] = count(n.deps)
      register n under triggers for each dep's NODE_COMPLETE
      if remainingDeps[n] == 0: dispatch(n)

  case NODE_COMPLETE x:
      for d in triggers[(NODE_COMPLETE, x)]:
          if --remainingDeps[d] == 0: dispatch(d)
      if x.type == ExpansionPoint: emit NEED_PLANNER{EXPANSION, scope=newSubgraph(x)}
      if x.type == Planner: mark owners[x.graph].live = false        // region dormant
                            drain any demand queued against that region
      if all nodes in graphs[x.graphId] terminal: emit GRAPH_COMPLETE
      notify Narrator + Dashboard

  case NODE_FAILED x:
      emit NEED_PLANNER{REPAIR, scope=graphOf(x)}                    // queued if region live-owned
      notify Narrator + Dashboard

dispatch(n): mark RUNNING, run forward() on async pool
on return: enqueue NODE_COMPLETE   |   on throw: enqueue NODE_FAILED
```

Scheduling is **workspace-wide**. A Planner's `emit()` feeds the same inbound queue → its mutations apply (and dependents dispatch) *while it runs*, concurrently with other region-owning planners.

**Built-in triggers:** (1) dependency-readiness, (2) `NODE_FAILED → NEED_PLANNER{REPAIR}`, (3) `ExpansionPoint complete → NEED_PLANNER{EXPANSION}`, (4) empty-ws `→ NEED_PLANNER{BOOTSTRAP}`, (5) `* → Narrator`, (6) `* → Dashboard`.

**Single event loop is load-bearing:** register-then-fire, dispatch-then-own, and queue-against-live-owner are race-free only because one serializer totally orders all events.

---

## Repair (MVP — no compensation)

`NODE_FAILED → NEED_PLANNER{REPAIR}`; graph-level cancel is mechanical:
1. If the region is live-owned, the demand waits until the owner releases (see hard case above); else proceed.
2. Runtime marks every node in the failed region `CANCELLED` (batch facts; discarded — safe by assumption #1). Other regions untouched (owner-scoped).
3. Dispatcher assigns a replacement planner (REPAIR jumps the queue) which roots a new region A′ and, reading the prior region's intent from the workspace, re-emits still-valid work + an alternative around the failure. Repair = *stop, discard, re-plan.*

---

## Live Dashboard (read-only)

Just another `*` subscriber on the event bus — a Narrator-class consumer rendering to a browser; no dashboard-specific runtime logic.
- Serializer's in-order `notify(event)` hook feeds an **SSE endpoint** (`GET /events`) → `text/event-stream`. SSE not WebSocket (one-way + free auto-reconnect).
- On connect: replay log (or snapshot) then stream live → late joiners never desync. Browser **folds the same event stream** → faithful projection, no separate state model.
- *Forward-compat:* the hook maps 1:1 onto Postgres `LISTEN/NOTIFY`.

**View:** graphs as boxes; nodes colored by status (PENDING grey / RUNNING blue-pulse / COMPLETE green / FAILED red / CANCELLED struck-through); edges as arrows (cross-graph dashed); ExpansionPoints as a distinct marker; `NEED_PLANNER` shows a planner being dispatched; repair strikes through a region while a fresh one blooms. Side panel tails Narrator + raw event log. Stack: static HTML + vanilla JS (or tiny D3/Cytoscape) + SSE. No build step.

---

## Showcase deliverable — Live Deep Research Agent

Read-only/idempotent tools (assumption #1), exercises every core claim visually, ships a useful artifact.

1. Question → empty workspace → executor emits `NEED_PLANNER{BOOTSTRAP}` → seed planner.
2. Seed planner fans out N **parallel sub-question graphs** (`web_search`→`fetch`→`extract`, idempotent reads), each its own owned graph, and places **ExpansionPoint** sentinels on the leaves it wants to react to.
3. As results land, ExpansionPoints complete → `NEED_PLANNER{EXPANSION}` → expansion planners root **new owned subgraphs** of follow-up work *while earlier work still runs* (streaming overlap + concurrent planners, on screen).
4. A dead link → `NODE_FAILED` → `NEED_PLANNER{REPAIR}` → **live repair**: the sub-region is cancelled and a replacement planner roots an alternative-source path (self-healing, on screen).
5. A **Narrator** node streams a running narrative.
6. A final **synthesis** node (cross-graph deps on the findings) emits a **cited report**.

**Wow moment:** type a question, *watch a research tree bloom, branch, run in parallel, dispatch fresh planners, and heal itself live* — then get a cited report. **Backup:** read-only codebase auditor.

---

## Acceptance tests (the spec is met iff all 13 pass)

1. **Streaming plan** — Planner streams `ADD_NODE`/`ADD_EDGE`; events apply incrementally.
2. **Overlap (core claim)** — A tool node begins `forward()` **before its planner's `forward()` returns**.
3. **Reactive dispatch** — A node dispatches as a direct reaction to its last dep's `NODE_COMPLETE`, no full scan.
4. **Derived graphs** — Parentless `ADD_NODE` emits one `GRAPH_CREATED`; child inherits; cross-graph dep edge doesn't merge.
5. **Bootstrap via demand** — Empty workspace → executor emits `NEED_PLANNER{BOOTSTRAP}` → seed planner. No hardcoded first-planner.
6. **Expansion via sentinel** — An ExpansionPoint completing causes the *runtime* to emit `NEED_PLANNER{EXPANSION}`; the node itself emits nothing.
7. **Concurrent planners / ownership guard** — Two planners owning disjoint graphs run concurrently; a write to a non-owned graph is rejected.
8. **One owner per region** — A `NEED_PLANNER` for a live-owned region is queued against the owner, not given a rival; it dispatches after the owner completes (region dormant).
9. **Repair during active expansion** — A `NODE_FAILED` in a region whose planner is still RUNNING does **not** spawn a rival or interrupt; repair dispatches only after the owner releases, then cancels the region and re-plans. No planner suspension/stack occurs.
10. **Parallelism** — Two independent graphs execute concurrently.
11. **In-place repair** — `NODE_FAILED` → cancels only the failed region, dispatches a replacement (jumping the queue), leaves other regions untouched; replacement re-emits valid prior work read from the workspace.
12. **Replay** — Replay from empty; workspace state, graph set, ownership map, trigger map identical.
13. **Showcase + dashboard** — Deep Research runs question → live tree → ≥1 visible repair → cited report, watched live (browser projection matches runtime).

---

## Build notes

- **Thinnest stack:** in-memory workspace + log behind one event loop/actor; async executor pool; 4 node types; flat-file append-only log; SSE endpoint + static dashboard. No DB, no build step. (Phase 2 = durable log + Postgres `LISTEN/NOTIFY`; RFC-006 = fleet.)
- **Determinism:** runtime determinism = replaying the **event log** reproduces state. Planners are non-deterministic and **not resumable** — the log of planner intent + runtime facts is the source of truth; never re-run planners. Completion ordering is recorded truth.
- **Projections are derived:** `graphs`, `owners`, `remainingDeps`, `triggers`, `pendingDemands`, browser view all rebuild by folding the log.
- **Termination guard:** cap total events / `NEED_PLANNER` re-spawns per region to prevent infinite re-plan loops.

---

## Future work (out of MVP)

- **RFC-006: Planner Fleets** — bounded pool, full triage dispatcher, specialized planner types, **cooperative planner abort** (low-latency repair without waiting for the owner), **partial repair** (curated/tagged preservation of healthy expansions instead of full-region cancel). The MVP's `NEED_PLANNER` + ExpansionPoint + 2 dispatch rules are the seam these drop onto.
- Conditional DAGs (predicate triggers), nested planners, `backward()`/compensation, durable/distributed runtime, human-in-the-loop nodes.

---

*Validate items 2, 3, 5, 9, and 11 first — streaming overlap, reactive dispatch, demand-bootstrap, repair-during-expansion, and in-place repair are the architecture. Everything else is plumbing or hardening.*
