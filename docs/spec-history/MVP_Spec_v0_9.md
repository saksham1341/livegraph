# Workspace Runtime — MVP Spec v0.9

**Goal:** Validate the core mechanism — a planner that *streams* mutations into a *live* workspace while execution runs concurrently, with in-place re-planning (repair) and deterministic replay — driven by a single **reactive event log**. Plus a **live dashboard** and **one showcase deliverable**.

**The one claim this MVP exists to prove:** a node can begin executing *before the planner has finished planning*, and re-planning *patches the live graph* instead of rebuilding it.

**v0.9 change — repair is node-level, not graph-level.** Cancellation is a runtime *fact* (ownership-agnostic, node-precise), so the repair cone is the **node-level downstream set** `{f} ∪ transitive consumers of f`, **not** the whole graph. Upstream results, **independent siblings in the same graph**, and unrelated graphs are all preserved and reused. Decouples the **graph** (ownership/parallelism unit) from the **node** (cancellation/repair unit). Removes whole-graph cancellation and the v0.8 "in-graph independents" caveat. (v0.8 authoring principle + no quarantine/abort; v0.7 region/cone; v0.6 repair-during-expansion + ExpansionPoint; v0.5 NEED_PLANNER + ownership; v0.4 dashboard+showcase; v0.3 derived graphs; v0.2 reactive scheduler.)

---

## Scope

**In:** in-memory workspace, single serialized event loop, demand-driven streaming planners (concurrent, graph-owned), reactive scheduler, parallel multi-graph execution, **node-level cone repair-by-replan**, append-only event log + replay, live read-only dashboard, one showcase demo.

**Out (deferred):** `backward()`/compensation, side-effecting/irreversible tools, cone quarantine, cooperative planner abort, live self-repair, immediate-dispatch repair (no owner wait), logical-dep reconnection, durable/DB persistence, nested planners, predicate/conditional triggers, **planner *fleet* — RFC-006**, distributed scheduling, human-in-the-loop, auth, retries, dashboard write-back.

**Load-bearing assumptions:**
1. Tool nodes are **side-effect-free or idempotent**. "Cancel" = abandon + discard; no revert.
2. **Conditions live inside nodes, not the scheduler.** Branching is in `forward()`; triggers match only event-type + node-id.
3. **Planners are not resumable.** Replay reconstructs state from a planner's *emitted events*, never by re-running it.
4. **Planners emit bounded batches and express depth via ExpansionPoints.**

---

## Two axes, never fused (v0.9 clarification)

| Axis | Unit | Set by | Governs |
|---|---|---|---|
| **Ownership / write** | **Graph** | `parent` (membership) + creator | who may *emit intent* into it; parallelism |
| **Cancellation / repair** | **Node** | downstream `deps` reachability | what a failure *invalidates* |

Cancellation is a runtime **fact**, not a planner write — so it is **node-precise and crosses graph boundaries freely**. Write-locality constrains only *re-creation* (intent), which a repair planner does in its **own fresh graph**. This is why repair can be node-scoped while ownership stays graph-scoped.

### The three edge-roles
| Relationship | Defined by | Governs |
|---|---|---|
| **Membership** | `parent` (at `ADD_NODE`) | which graph a node belongs to; ownership |
| **Readiness** | `deps[]` / `ADD_EDGE` | when a node may dispatch |
| **Repair reachability** | `deps[]` / `ADD_EDGE`, downstream | the node-level repair cone |

A cross-graph dep edge does **not** merge graphs (membership is parent-only) yet **does** define repair reachability.

---

## Core objects

- **Workspace** — canonical state. Graphs + the event log. Mutated only by folding the log.
- **Graph** — a parent-rooted tree; the **ownership / write-locality / parallelism** unit. Derived; lifecycle (`GRAPH_CREATED`/`GRAPH_COMPLETE`) recorded as facts. A graph may legitimately contain `CANCELLED` "holes" after a node-level repair; it `GRAPH_COMPLETE`s when all its nodes are terminal.
- **Region** — a planner's **dispatch scope**: one-or-more graphs (BOOTSTRAP/EXPANSION → one fresh graph; REPAIR → the repair planner roots a fresh graph for the cone).
- **Node** — the only executable primitive; the **cancellation / repair** unit. Type, inputs, `deps[]`, immutable `graphId`, `ownerId`, status.
- **Event log** — single append-only ordered stream; all projections are pure folds of it.

### Node types & contract (no `backward()`)
```
type NodeType = "Planner" | "Tool" | "Narrator" | "ExpansionPoint"
status: PENDING -> RUNNING -> COMPLETE | FAILED | CANCELLED
async forward(ctx) -> result        // branching logic lives HERE, opaque to runtime
```
- **Tool / Narrator** — pure/read-only; only produce results.
- **Planner** — emits *intent* via `ctx.emit()`, write-local to graphs it owns.
- **ExpansionPoint** — sentinel; no-op `forward()`; on completion the **runtime** emits `NEED_PLANNER{EXPANSION}`.

---

## Region, ownership & node-level repair cone

### Graph identity (membership)
At `ADD_NODE`: `graphId = parent ? graphOf(parent) : mint()+emit GRAPH_CREATED`. Immutable.

### Ownership
- `owner(graph)` = the planner whose emit created the graph's **root** node. Immutable — **no transfer**. A planner may own several graphs.
- `live(graph)` = owner currently RUNNING; else **dormant**.
- **Write locality (enforced):** a planner may emit writes only for graphs it owns; the serializer rejects writes to non-owned graphs. Reads (dep edges into its own nodes from any node) are unrestricted.

### Node-level repair cone
```
computeCone(f):                                  # f = the failed node
    cone = {f}
    frontier = consumers(f)                       # reverse dep-edge traversal (downstream), NODE-level
    while frontier:
        n = pop; if n in cone: continue
        cone.add(n); frontier += consumers(n)
    return cone                                   # a SET of NODES (may span graphs)
```
**Excluded by construction:** f's upstream (completed → reused), independent siblings in f's own graph (not downstream → keep running, reused), all unrelated graphs. Only the genuinely invalidated nodes are in the cone.

### Repair flow
```
on NODE_FAILED(f):
    cone = computeCone(f)                                          # node-level
    if cone overlaps an in-flight/queued repair: merge demands     # cone coalescing (node sets)
    if owner(graphOf(f)) is LIVE:
        queue REPAIR until that owner releases                     # so f's downstream intent is complete
        # independent siblings keep dispatching/completing during the wait
    else:
        cancel exactly the cone nodes (batch CANCELLED facts, across graphs)   # node-precise, ownership-agnostic
        dispatch ONE repair planner; it roots a FRESH graph, re-creates the cone
        # reading the workspace, wiring cross-graph read-deps to surviving upstream/independent results
```
**Independent siblings dispatch and are reused** — they are never in the cone. **Upstream is reused.** **Degenerate case:** f has no consumers → cone = {f} → just f is re-planned.

*Why waiting is cheap:* the cone's downstream nodes are gated (depend on f's `NODE_COMPLETE`, which never arrives) → none can dispatch. The only thing "waited on" is f's bounded owning batch (assumption #4), and independents run throughout. No quarantine, no abort needed.

---

## Planner lifecycle & dispatch

**A planner is just a node.** No standing planner; one exists only because something *demanded* planning. Every spawn routes through `NEED_PLANNER` → the dispatcher.

### Authoring principle — bounded batches, gated depth
Pure authoring convention; zero new runtime machinery (uses the existing ExpansionPoint). A planner emits a **bounded batch** and expresses depth by placing **ExpansionPoints** (fire only on upstream `NODE_COMPLETE`), so a failure cuts off downstream planning before it happens.

### Dispatch rules (mechanical — who/where, never what)
- **One owner per region** — a demand for a live-owned region is queued against the owner (fires on release); never a rival.
- **Cone coalescing** — overlapping repair cones (node sets) merge into one demand.
- **Repair preempts expansion** — dispatch-queue priority only (bounded capacity, RFC-006). Never interrupts/pauses/stacks a running planner.

**Concurrency safety** = serializer atomicity + write-locality over owned graphs ⇒ planners run concurrently over disjoint graphs, no lock.

**Repair during active expansion (node-level now):** a `NODE_FAILED` whose owning graph is live → REPAIR waits for that owner to release, then cancels only the node-level cone and dispatches one repair planner into a fresh graph. Independents keep running; no suspend/resume (assumption #3); healthy work re-emitted by reading the workspace.

---

## Event protocol — two disjoint vocabularies

**Intent mutations — only Planner nodes** (write-local to owned graphs):
```
ADD_NODE {nodeId, parent?, type, inputs, deps[]}   UPDATE_NODE {nodeId, fields}
DELETE_NODE {nodeId}   ADD_EDGE {from, to}   DELETE_EDGE {from, to}
```
**Fact events — only scheduler/executor/runtime:**
```
NEED_PLANNER {reason, scopeHint}   // BOOTSTRAP(empty ws) | REPAIR(node-level cone of NODE_FAILED) | EXPANSION(ExpansionPoint complete)
GRAPH_CREATED {graphId}   NODE_COMPLETE {nodeId, result}   NODE_FAILED {nodeId, error}   GRAPH_COMPLETE {graphId}
```
**Facts in, intent out, runtime stays dumb.** Nodes never emit events. (Node-level cancellation is a fact the runtime emits, ownership-agnostic.)

---

## Reactive scheduler (single serialized event loop)

Pure projections: `graphs`, `owners` (graphId→{plannerId, live?}), `revDeps` (consumer index, node-level), `remainingDeps`, `triggers` (eventKey=`(eventType,nodeId)`), `pendingDemands`.

```
on event E (serialized, appended, then notify() → Dashboard):

  workspace empty AND nothing schedulable: executor emits NEED_PLANNER{BOOTSTRAP}

  NEED_PLANNER{reason, scope}:
      if scope has a LIVE owner: queue against region; else dispatch planner scoped to scope (REPAIR jumps queue)

  ADD_NODE n:
      reject if emitter doesn't own n's target graph                # write-locality guard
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
      cone = computeCone(x)                                         # node-level set via revDeps
      merge overlapping in-flight cones
      if owner(graphOf(x)) live: queue REPAIR until it releases
      else: cancel exactly the cone nodes (across graphs); emit NEED_PLANNER{REPAIR, scope=freshGraph}
      notify Narrator + Dashboard

dispatch(n): mark RUNNING, run forward() on async pool
on return: enqueue NODE_COMPLETE | on throw: enqueue NODE_FAILED
```

A Planner's `emit()` feeds the same inbound queue → mutations apply (and dependents dispatch) *while it runs*, concurrently with other graph-owning planners. **Single event loop is load-bearing:** register-then-fire, dispatch-then-own, queue-against-live-owner, node-precise cone-cancel are race-free only because one serializer totally orders all events.

---

## Repair (MVP — no compensation)

`NODE_FAILED → node-level cone → NEED_PLANNER{REPAIR}`. The runtime cancels exactly the cone nodes (ownership-agnostic facts, across graphs). The replacement planner roots a **fresh graph**, re-creates the cone re-planned, and wires cross-graph read-deps to **surviving upstream + independent results**. Repair = *stop the invalidated downstream nodes, discard them, re-plan them — keep everything else.*

---

## Live Dashboard (read-only)

Just another `*` subscriber on the event bus (Narrator-class). Serializer's in-order `notify(event)` hook → **SSE** (`GET /events`, `text/event-stream`; maps 1:1 to Postgres `LISTEN/NOTIFY` later). On connect: replay log then stream live → faithful browser projection. **View:** graphs as boxes; nodes colored by status (PENDING grey / RUNNING blue-pulse / COMPLETE green / FAILED red / CANCELLED struck-through); dep edges as arrows (cross-graph dashed); ExpansionPoints distinct; a repair **strikes through only the invalidated downstream nodes** (independents stay green) while a fresh repair graph blooms wired back to the survivors. Side panel tails Narrator + raw log. Static HTML + vanilla JS (or tiny D3/Cytoscape) + SSE; no build step.

---

## Showcase deliverable — Live Deep Research Agent

Read-only/idempotent tools; bounded-batch + gated-depth planner; ships a cited report.
1. Question → empty workspace → `NEED_PLANNER{BOOTSTRAP}` → seed planner.
2. Seed planner emits a bounded fan-out of N sub-question graphs (`web_search`→`fetch`→`extract`) + ExpansionPoints on leaves.
3. Results land → ExpansionPoints fire → `NEED_PLANNER{EXPANSION}` → expansion planners root new owned subgraphs *while earlier work runs*.
4. Dead `fetch` → `NODE_FAILED` → node-level cone = {fetch, extract, downstream follow-ups}; the completed `search` and all *other* sub-question chains are **untouched and reused** → repair re-plans only the broken sub-path from the surviving `search` result.
5. **Narrator** streams a running narrative.
6. Final **synthesis** node (cross-graph deps on findings) emits a **cited report**.

**Wow moment:** type a question, *watch a research tree bloom, branch, run in parallel, and surgically heal just the broken sub-path live* (the rest keeps running) — then get a cited report. **Backup:** read-only codebase auditor.

---

## Acceptance tests (met iff all 17 pass)

1. **Streaming plan** — Planner streams `ADD_NODE`/`ADD_EDGE`; events apply incrementally.
2. **Overlap (core)** — A tool node begins `forward()` before its planner's `forward()` returns.
3. **Reactive dispatch** — A node dispatches as a direct reaction to its last dep's `NODE_COMPLETE`, no full scan.
4. **Derived graphs** — Parentless `ADD_NODE`→one `GRAPH_CREATED`; child inherits; cross-graph dep edge does not merge.
5. **Bootstrap via demand** — Empty workspace → `NEED_PLANNER{BOOTSTRAP}` → seed planner.
6. **Expansion via sentinel** — ExpansionPoint completion makes the *runtime* emit `NEED_PLANNER{EXPANSION}`; node emits nothing.
7. **Concurrent planners / ownership guard** — Disjoint-graph planners run concurrently; write to a non-owned graph is rejected.
8. **One owner per region** — Demand for a live-owned region is queued; dispatches after it goes dormant.
9. **Repair during active expansion** — `NODE_FAILED` in a live-owned graph doesn't spawn a rival/interrupt; repair runs after the owner releases.
10. **Node-level cone** — A failure cancels exactly `{f} ∪ transitive downstream consumers`, spanning graphs as needed.
11. **Independent siblings survive** — A node in the **same graph** as f but **not downstream** of it keeps dispatching, completes, and its result is reused by repair. (The v0.9 fix.)
12. **Upstream reuse** — f's completed upstream (even in the same graph) is not cancelled and is reused.
13. **Cone degenerate** — f with no consumers → cone = {f}.
14. **Downstream gating** — After `NODE_FAILED`, no cone node ever dispatches (dep never completes).
15. **Cone coalescing** — Two failures with overlapping node-level cones merge into one repair planner.
16. **Replay** — Replay from empty; workspace, graph set, ownership map, trigger map identical.
17. **Showcase + dashboard** — Deep Research: question → live tree → ≥1 surgical sub-path repair (rest untouched) → cited report, watched live.

---

## Build notes

- **Thinnest stack:** in-memory workspace + log behind one event loop/actor; async executor pool; 4 node types; `revDeps` node-level consumer index; flat-file append-only log; SSE endpoint + static dashboard. No DB, no build step. (Phase 2 = durable log + `LISTEN/NOTIFY`; RFC-006 = fleet.)
- **Determinism:** runtime determinism = replaying the **event log** reproduces state. Planners are non-deterministic & not resumable — log of intent + facts is the source of truth. Completion ordering is recorded truth.
- **Projections derived, never primary:** `graphs`, `owners`, `revDeps`, `remainingDeps`, `triggers`, `pendingDemands`, browser view all rebuild by folding the log.
- **Termination guard:** cap total events / `NEED_PLANNER` re-spawns per cone to prevent infinite re-plan loops.

---

## Future work (out of MVP)

- **RFC-006: Planner Fleets** — bounded pool, triage classes, specialized planner types, cooperative planner abort, immediate-dispatch repair (no owner wait), logical-dep reconnection (downstream consumers auto-rebind to the repaired producer instead of being re-created).
- **Live self-repair** — feed `NODE_FAILED` to the live owning planner so it adapts in-flight. Needs event-consuming planners; product build.
- Conditional DAGs (predicate triggers), nested planners, `backward()`/compensation, durable/distributed runtime, human-in-the-loop nodes.

---

*Validate items 2, 3, 5, 10, 11 first — streaming overlap, reactive dispatch, demand-bootstrap, node-level cone, and independent-sibling survival are the architecture. Everything else is plumbing or hardening.*
