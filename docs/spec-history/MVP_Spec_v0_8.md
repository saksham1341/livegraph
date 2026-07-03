# Workspace Runtime — MVP Spec v0.8

**Goal:** Validate the core mechanism — a planner that *streams* mutations into a *live* workspace while execution runs concurrently, with in-place re-planning (repair) and deterministic replay — driven by a single **reactive event log**. Plus a **live dashboard** and **one showcase deliverable**.

**The one claim this MVP exists to prove:** a node can begin executing *before the planner has finished planning*, and re-planning *patches the live graph* instead of rebuilding it.

**v0.8 change — repair-waste resolved by authoring, not machinery.** Adds the **bounded-batch + gated-depth planner authoring principle** and documents why **queue-until-release repair wastes ~nothing** (the downstream cone is gated and undispatchable; in-graph independents are handled by graph granularity). Records that **cone quarantine and cooperative abort are explicitly out of MVP** (the cone has nothing dispatchable, so quarantine is pointless; abort's residual is negligible once depth is gated). (v0.7 finalized region/cone; v0.6 repair-during-expansion + ExpansionPoint; v0.5 NEED_PLANNER + ownership; v0.4 dashboard+showcase; v0.3 derived graphs; v0.2 reactive scheduler.)

---

## Scope

**In:** in-memory workspace, single serialized event loop, demand-driven streaming planners (concurrent, graph-owned), reactive scheduler, parallel multi-graph execution, cone-scoped repair-by-replan, append-only event log + replay, live read-only dashboard, one showcase demo.

**Out (deferred):** `backward()`/compensation, side-effecting/irreversible tools, **cone quarantine, cooperative planner abort, live self-repair, partial (sub-graph) repair, logical-dep reconnection**, durable/DB persistence, nested planners, predicate/conditional triggers, **planner *fleet* — RFC-006**, distributed scheduling, human-in-the-loop, auth, retries, dashboard write-back.

**Load-bearing assumptions:**
1. Tool nodes are **side-effect-free or idempotent**. "Cancel" = abandon + discard; no revert. (Cone-repair may re-run completed idempotent work — safe by this.)
2. **Conditions live inside nodes, not the scheduler.** Branching is in `forward()`; triggers match only event-type + node-id.
3. **Planners are not resumable.** Replay reconstructs state from a planner's *emitted events*, never by re-running it.
4. **Planners emit bounded batches and express depth via ExpansionPoints** (the authoring principle — see below). This is what keeps repair cheap.

---

## The three edge-roles (terminology)

| Relationship | Defined by | Governs |
|---|---|---|
| **Membership** | `parent` (set at `ADD_NODE`) | which graph a node belongs to; ownership |
| **Readiness** | `deps[]` / `ADD_EDGE` | when a node may dispatch |
| **Repair reachability** | `deps[]` / `ADD_EDGE`, followed *downstream* | what a failure invalidates (the cone) |

`deps` do double duty (readiness + repair reachability); `parent` is **purely** membership. A cross-graph dep edge **does not merge graphs** (membership is parent-only) yet **does** define repair scope (reachability is deps).

---

## Core objects

- **Workspace** — canonical state. Graphs + the event log. Mutated only by folding the log.
- **Graph** — a parent-rooted tree of nodes; the **unit of membership, ownership, and whole-graph cancellation**. Derived; lifecycle (`GRAPH_CREATED`/`GRAPH_COMPLETE`) recorded as facts.
- **Region** — a planner's **dispatch scope**: one-or-more graphs. BOOTSTRAP/EXPANSION → one fresh graph; REPAIR → the **cone**.
- **Node** — the only executable primitive. Type, inputs, `deps[]`, immutable `graphId`, `ownerId`, status.
- **Event log** — single append-only ordered stream; all projections are pure folds of it.

### Node types & contract (no `backward()`)
```
type NodeType = "Planner" | "Tool" | "Narrator" | "ExpansionPoint"
status: PENDING -> RUNNING -> COMPLETE | FAILED | CANCELLED
async forward(ctx) -> result        // branching logic lives HERE, opaque to runtime
```
- **Tool / Narrator** — pure/read-only; only produce results.
- **Planner** — emits *intent* via `ctx.emit()`, write-local to graphs it owns.
- **ExpansionPoint** — sentinel; no-op `forward()`; on completion the **runtime** emits `NEED_PLANNER{EXPANSION}` (node emits nothing).

---

## Region & repair-cone determination

### Graph identity (membership)
At `ADD_NODE`: `graphId = parent ? graphOf(parent) : mint()+emit GRAPH_CREATED`. Immutable. A graph = nodes sharing a `graphId` (a parent-rooted tree).

### Ownership
- `owner(graph)` = the planner whose emit created the graph's **root** node. Immutable — **no transfer**. A planner may own **several** graphs.
- `live(graph)` = its owner is currently RUNNING; else **dormant**.
- **Write locality (enforced):** a planner may emit writes only for graphs it owns; the serializer rejects writes to non-owned graphs. Reads (dep edges into its own nodes) are unrestricted.

### Region per `NEED_PLANNER` reason (scopeHint)
- **BOOTSTRAP** → one fresh top-level graph.
- **EXPANSION** → one fresh subgraph; `scopeHint` = the watched leaf ids.
- **REPAIR** → the **downstream cone** of the failed node.

### Downstream cone (repair scope)
```
computeCone(f):
    visited = nodes(graphOf(f))                  # seed = whole failed graph (coarse; planner-tunable)
    frontier = consumers(visited)                # reverse dep-edge traversal (downstream)
    while frontier:
        n = pop; if n in visited: continue
        visited.add(n); frontier += consumers(n)
    return { graphOf(n) for n in visited }       # a SET of WHOLE graphs
```
Graphs not in the cone are never touched → independent parallel work is preserved.

### Repair flow
```
on NODE_FAILED(f):
    cone = computeCone(f)
    if cone overlaps an in-flight/queued repair: merge into one demand        # cone coalescing
    if any graph in cone is live-owned:
        queue REPAIR until ALL cone owners release (go dormant)               # queue-against-owner
    else:
        cancel every node in every graph of the cone (batch CANCELLED facts)
        dispatch ONE repair planner scoped to the cone (REPAIR jumps the queue)
        # planner reads workspace: REUSES surviving upstream COMPLETE results (outside cone),
        # re-creates the failed work + its consumers in fresh graph(s), correctly wired
```
**Degenerate case:** no downstream consumers → cone = {failed graph} → single-graph repair.
**Granularity is the planner's lever:** chain-as-one-graph repairs coarsely; split-into-graphs repairs finely. Chosen by parent assignment.

### Why queue-until-release wastes ~nothing (resolved in v0.8)
When a node fails *while its owning planner P is still live*, we wait for P to complete before repairing. This is cheap, not wasteful, because:
- **The downstream cone is gated and undispatchable.** Every downstream cone node depends (transitively) on the failed node's `NODE_COMPLETE`, which never arrives — so none of them can ever dispatch or run. Downstream *expansion planners* are likewise gated (their ExpansionPoints never fire) → they were never spawned and cannot be "burning time." There is no big downstream computation in flight to waste.
- **In-graph independents are a granularity choice, not a runtime problem.** The only cone nodes that *could* still dispatch are independent siblings bundled into the failed node's own graph. Keep independent work in **separate graphs** (the granularity lever) and the failed graph holds only the failed node + its lineage → nothing dispatchable.
- **Residual = P's own bounded batch.** All that "waits" is P finishing its current batch (planning tokens). Assumption #4 keeps that batch small.

Therefore **cone quarantine is unnecessary** (nothing dispatchable to quarantine) and **cooperative abort is unnecessary** (residual is negligible). Both stay out of MVP. *(Live self-repair — feeding the failure to P so it adapts in-flight — is the elegant upgrade; deferred to the product build / RFC-006.)*

---

## Planner lifecycle & dispatch

**A planner is just a node.** No standing planner; one exists only because something *demanded* planning. Every spawn routes through `NEED_PLANNER` → the dispatcher.

### Planner authoring principle — bounded batches, gated depth (new in v0.8)
**Pure authoring convention — zero new runtime machinery; uses the existing ExpansionPoint.**
- A planner emits a **bounded batch** of nodes, not a deep speculative tree.
- It expresses *depth* by placing **ExpansionPoints** on the leaves whose results should drive the next layer. ExpansionPoints fire only on upstream `NODE_COMPLETE`, so a failure **cuts off all downstream planning before it happens** — the gates simply never open.
This is what makes queue-until-release repair cheap by construction. It is realized in *how the planner is written and prompted* (e.g. the showcase planner), not in the runtime.

### Dispatch rules (mechanical — who/where, never what)
- **One owner per region** — a demand for a live-owned region is queued against the owner (fires on release); for REPAIR this extends to *all* cone graphs (wait until every cone owner is dormant). Never a rival.
- **Cone coalescing** — overlapping repair cones merge into one demand.
- **Repair preempts expansion** — dispatch-queue priority only (under bounded capacity, RFC-006). Never interrupts/pauses/stacks a running planner.

**Concurrency safety** = serializer atomicity + write-locality over owned graphs ⇒ planners run concurrently over disjoint graphs, no lock.

---

## Event protocol — two disjoint vocabularies

**Intent mutations — only Planner nodes** (write-local to owned graphs):
```
ADD_NODE {nodeId, parent?, type, inputs, deps[]}   UPDATE_NODE {nodeId, fields}
DELETE_NODE {nodeId}   ADD_EDGE {from, to}   DELETE_EDGE {from, to}
```
**Fact events — only scheduler/executor/runtime:**
```
NEED_PLANNER {reason, scopeHint}   // BOOTSTRAP(empty ws) | REPAIR(cone of NODE_FAILED) | EXPANSION(ExpansionPoint complete)
GRAPH_CREATED {graphId}   NODE_COMPLETE {nodeId, result}   NODE_FAILED {nodeId, error}   GRAPH_COMPLETE {graphId}
```
**Facts in, intent out, runtime stays dumb.** Nodes never emit events.

---

## Reactive scheduler (single serialized event loop)

Pure projections: `graphs`, `owners` (graphId→{plannerId, live?}), `revDeps` (consumer index, for cones), `remainingDeps`, `triggers` (eventKey=`(eventType,nodeId)`, no predicates), `pendingDemands`.

```
on event E (serialized, appended, then notify() → Dashboard):

  workspace empty AND nothing schedulable: executor emits NEED_PLANNER{BOOTSTRAP}

  NEED_PLANNER{reason, scope}:
      if scope (any graph) has a LIVE owner: queue against region(s)
      else: dispatch planner scoped to scope (mint graph(s) as needed); mark owners live  (REPAIR jumps queue)

  ADD_NODE n:
      reject if emitter doesn't own n's target graph                        # write-locality guard
      n.graphId = n.parent ? graphOf(n.parent) : mint()+emit GRAPH_CREATED
      n.ownerId = emitter; graphs[n.graphId].add(n)
      remainingDeps[n] = count(n.deps); index n in revDeps for each dep
      register n under triggers for each dep's NODE_COMPLETE
      if remainingDeps[n]==0: dispatch(n)

  NODE_COMPLETE x:
      for d in triggers[(NODE_COMPLETE, x)]: if --remainingDeps[d]==0: dispatch(d)
      if x.type==ExpansionPoint: emit NEED_PLANNER{EXPANSION, scope=newSubgraph(x)}
      if x.type==Planner: owners[x.graph].live=false; drain demands queued on now-dormant graphs
      if all nodes in graphs[x.graphId] terminal: emit GRAPH_COMPLETE
      notify Narrator + Dashboard

  NODE_FAILED x:
      cone = computeCone(x) via revDeps
      merge overlapping in-flight repair cones
      if any cone graph live-owned: queue REPAIR until all release
      else: cancel all cone nodes; emit NEED_PLANNER{REPAIR, scope=cone}
      notify Narrator + Dashboard

dispatch(n): mark RUNNING, run forward() on async pool
on return: enqueue NODE_COMPLETE | on throw: enqueue NODE_FAILED
```

A Planner's `emit()` feeds the same inbound queue → mutations apply (and dependents dispatch) *while it runs*, concurrently with other graph-owning planners. **Single event loop is load-bearing:** register-then-fire, dispatch-then-own, queue-against-live-owner, cone-cancel are race-free only because one serializer totally orders all events.

---

## Repair (MVP — no compensation)

`NODE_FAILED → cone → NEED_PLANNER{REPAIR}`; cancellation is mechanical & whole-graph over the cone. The replacement planner roots fresh graph(s), reuses surviving upstream results (outside the cone), re-emits the failed work + consumers correctly wired. Repair = *stop the invalidated cone, discard it, re-plan it.* Waiting for live cone owners is cheap (cone is gated/undispatchable — see above); no quarantine, no abort.

---

## Live Dashboard (read-only)

Just another `*` subscriber on the event bus (Narrator-class). Serializer's in-order `notify(event)` hook → **SSE** (`GET /events`, `text/event-stream`; one-way + auto-reconnect; maps 1:1 to Postgres `LISTEN/NOTIFY` later). On connect: replay log then stream live → late joiners never desync; browser folds the same stream → faithful projection. **View:** graphs as boxes; nodes colored by status (PENDING grey / RUNNING blue-pulse / COMPLETE green / FAILED red / CANCELLED struck-through); dep edges as arrows (cross-graph dashed); ExpansionPoints distinct; repair strikes through the whole cone while fresh graphs bloom. Side panel tails Narrator + raw log. Static HTML + vanilla JS (or tiny D3/Cytoscape) + SSE; no build step.

---

## Showcase deliverable — Live Deep Research Agent

Read-only/idempotent tools; exercises every claim visually; ships a cited report. Planner follows the **bounded-batch + gated-depth** principle.
1. Question → empty workspace → `NEED_PLANNER{BOOTSTRAP}` → seed planner.
2. Seed planner emits a **bounded** fan-out of N sub-question graphs (`web_search`→`fetch`→`extract`, each its own owned graph) + places **ExpansionPoints** on leaves (depth is gated, not inline).
3. Results land → ExpansionPoints fire → `NEED_PLANNER{EXPANSION}` → expansion planners root new owned subgraphs *while earlier work runs*.
4. Dead link → `NODE_FAILED` → cone (that search graph + the synthesis graph depending on it; other searches untouched, and downstream follow-ups were never planned because their gates never fired) → **live repair** re-plans the cone.
5. **Narrator** streams a running narrative.
6. Final **synthesis** node (cross-graph deps on findings) emits a **cited report**.

**Wow moment:** type a question, *watch a research tree bloom, branch, run in parallel, and heal an invalidated cone live* — then get a cited report. **Backup:** read-only codebase auditor.

---

## Acceptance tests (met iff all 16 pass)

1. **Streaming plan** — Planner streams `ADD_NODE`/`ADD_EDGE`; events apply incrementally.
2. **Overlap (core)** — A tool node begins `forward()` before its planner's `forward()` returns.
3. **Reactive dispatch** — A node dispatches as a direct reaction to its last dep's `NODE_COMPLETE`, no full scan.
4. **Derived graphs** — Parentless `ADD_NODE`→one `GRAPH_CREATED`; child inherits; cross-graph dep edge does not merge.
5. **Bootstrap via demand** — Empty workspace → `NEED_PLANNER{BOOTSTRAP}` → seed planner.
6. **Expansion via sentinel** — ExpansionPoint completion makes the *runtime* emit `NEED_PLANNER{EXPANSION}`; node emits nothing.
7. **Concurrent planners / ownership guard** — Disjoint-graph planners run concurrently; write to a non-owned graph is rejected.
8. **One owner per region** — Demand for a live-owned region is queued against the owner; dispatches after it goes dormant.
9. **Repair during active expansion** — `NODE_FAILED` whose cone is live-owned doesn't spawn a rival/interrupt; repair runs after all cone owners release.
10. **Cone scope** — A failure with cross-graph downstream consumers cancels exactly {failed graph ∪ downstream graphs}; an independent graph not downstream is untouched.
11. **Cone degenerate** — A failure with no downstream consumers → cone = {failed graph}.
12. **Downstream gating** — After a `NODE_FAILED`, no node in the downstream cone ever dispatches (its dep never completes). Confirms quarantine is unnecessary.
13. **Upstream reuse** — Repair reuses surviving upstream COMPLETE results (outside the cone); not re-run.
14. **Cone coalescing** — Two failures with overlapping cones merge into one repair planner.
15. **Replay** — Replay from empty; workspace, graph set, ownership map, trigger map identical.
16. **Showcase + dashboard** — Deep Research: question → live tree → ≥1 visible cone repair → cited report, watched live (browser projection matches runtime).

---

## Build notes

- **Thinnest stack:** in-memory workspace + log behind one event loop/actor; async executor pool; 4 node types; `revDeps` consumer index; flat-file append-only log; SSE endpoint + static dashboard. No DB, no build step. (Phase 2 = durable log + `LISTEN/NOTIFY`; RFC-006 = fleet.)
- **Determinism:** runtime determinism = replaying the **event log** reproduces state. Planners are non-deterministic & not resumable — log of intent + facts is the source of truth; never re-run planners. Completion ordering is recorded truth.
- **Projections derived, never primary:** `graphs`, `owners`, `revDeps`, `remainingDeps`, `triggers`, `pendingDemands`, browser view all rebuild by folding the log.
- **Termination guard:** cap total events / `NEED_PLANNER` re-spawns per region to prevent infinite re-plan loops.

---

## Future work (out of MVP)

- **RFC-006: Planner Fleets** — bounded pool, triage classes, specialized planner types, cooperative planner abort, partial (sub-graph) repair, logical-dep reconnection.
- **Live self-repair** — feed `NODE_FAILED` to the live owning planner so it adapts in-flight (no cancel-replan cycle). Needs event-consuming planners; targeted at the product build.
- Conditional DAGs (predicate triggers), nested planners, `backward()`/compensation, durable/distributed runtime, human-in-the-loop nodes.

---

*Validate items 2, 3, 5, 9, 10, 12 first — streaming overlap, reactive dispatch, demand-bootstrap, repair-during-expansion, cone scope, and downstream gating are the architecture. Everything else is plumbing or hardening.*
