# Workspace Runtime — MVP Spec v0.7

**Goal:** Validate the core mechanism — a planner that *streams* mutations into a *live* workspace while execution runs concurrently, with in-place re-planning (repair) and deterministic replay — driven by a single **reactive event log**. Plus a **live dashboard** and **one showcase deliverable**.

**The one claim this MVP exists to prove:** a node can begin executing *before the planner has finished planning*, and re-planning *patches the live graph* instead of rebuilding it.

**v0.7 change — region determination finalized.** "Region" is disambiguated into three edge-roles; repair scope is defined as the **downstream cone** (a set of whole graphs reachable downstream of a failure via dependency edges), with overlapping-cone coalescing and queue-until-all-owners-release. Degenerates to v0.6 single-graph repair when there are no cross-graph dependents. (v0.6 resolved repair-during-expansion + ExpansionPoint; v0.5 NEED_PLANNER + ownership; v0.4 dashboard+showcase; v0.3 derived graphs; v0.2 reactive scheduler.)

---

## Scope

**In:** in-memory workspace, single serialized event loop, demand-driven streaming planners (concurrent, graph-owned), reactive scheduler, parallel multi-graph execution, cone-scoped repair-by-replan, append-only event log + replay, live read-only dashboard, one showcase demo.

**Out (deferred):** `backward()`/compensation, side-effecting/irreversible tools, cooperative planner abort & partial (sub-graph) repair, logical-dep reconnection, durable/DB persistence, nested planners, predicate/conditional triggers, **planner *fleet* (bounded pool/triage/specialized types) — RFC-006**, distributed scheduling, human-in-the-loop, auth, retries, dashboard write-back.

**Load-bearing assumptions:**
1. Tool nodes are **side-effect-free or idempotent**. "Cancel" = abandon + discard; no revert. (Cone-repair may re-run completed idempotent work — safe by this.)
2. **Conditions live inside nodes, not the scheduler.** Branching is in `forward()`; triggers match only event-type + node-id.
3. **Planners are not resumable.** Replay reconstructs state from a planner's *emitted events*, never by re-running it.

---

## The three edge-roles (finalized terminology)

Three independent relationships, each governing exactly one thing. Do not conflate.

| Relationship | Defined by | Governs |
|---|---|---|
| **Membership** | `parent` (set at `ADD_NODE`) | which graph a node belongs to; ownership |
| **Readiness** | `deps[]` / `ADD_EDGE` | when a node may dispatch |
| **Repair reachability** | `deps[]` / `ADD_EDGE`, followed *downstream* | what a failure invalidates (the cone) |

`deps` do double duty (readiness + repair reachability); `parent` is **purely** membership. This is why a cross-graph dep edge **does not merge graphs** (membership is parent-only) yet **does** define repair scope (reachability is deps).

---

## Core objects

- **Workspace** — canonical state. Graphs + the event log. Mutated only by folding the log.
- **Graph** — a parent-rooted tree of nodes; the **unit of membership, ownership, and whole-graph cancellation**. Derived (never written directly); lifecycle (`GRAPH_CREATED`/`GRAPH_COMPLETE`) recorded as facts.
- **Region** — a planner's **dispatch scope**: one-or-more graphs. BOOTSTRAP/EXPANSION → one fresh graph; REPAIR → the **cone** (a set of graphs).
- **Node** — the only executable primitive. Type, inputs, `deps[]`, immutable `graphId`, `ownerId` (creating planner), status.
- **Event log** — single append-only ordered stream; all projections are pure folds of it.

### Node types & contract (no `backward()`)
```
type NodeType = "Planner" | "Tool" | "Narrator" | "ExpansionPoint"
status: PENDING -> RUNNING -> COMPLETE | FAILED | CANCELLED
async forward(ctx) -> result        // branching logic lives HERE, opaque to runtime
```
- **Tool / Narrator** — pure/read-only; only produce results.
- **Planner** — emits *intent* via `ctx.emit()`, write-local to graphs it owns.
- **ExpansionPoint** — sentinel; no-op `forward()`; on completion the **runtime** emits `NEED_PLANNER{EXPANSION}` (the node itself emits nothing).

---

## Region & repair-cone determination (finalized algorithm)

### Graph identity (membership)
At `ADD_NODE`: `graphId = parent ? graphOf(parent) : mint()+emit GRAPH_CREATED`. Immutable. A graph = the set of nodes sharing a `graphId` (a parent-rooted tree).

### Ownership
- `owner(graph)` = the planner whose emit created the graph's **root** node. Immutable — **no transfer**.
- A planner may own **several** graphs (e.g. the seed planner roots one per sub-question).
- `live(graph)` = its owner is currently RUNNING; otherwise **dormant**.
- **Write locality (enforced):** a planner may emit `ADD_NODE`(with parent in)/`UPDATE_NODE`/`DELETE_NODE` only for graphs it owns; the serializer rejects writes to non-owned graphs. Reads (dep edges into its own nodes from any node) are unrestricted.

### Region per `NEED_PLANNER` reason (scopeHint)
- **BOOTSTRAP** → mint one fresh top-level graph.
- **EXPANSION** → mint one fresh subgraph; `scopeHint` = the watched leaf ids (so the planner wires deps to them).
- **REPAIR** → the **downstream cone** of the failed node (set of graphIds).

### Downstream cone (the repair scope)
```
computeCone(f):
    visited = nodes(graphOf(f))                  # seed = whole failed graph (coarse; planner-tunable)
    frontier = consumers(visited)                # reverse dep-edge traversal: nodes that depend on these
    while frontier:
        n = pop; if n in visited: continue
        visited.add(n); frontier += consumers(n)
    return { graphOf(n) for n in visited }       # a SET of WHOLE graphs
```
A graph is in the cone if it contains the failed graph or any transitive downstream consumer of it. Graphs **not** in the cone are never touched → independent parallel work is preserved (this is the formal localization guarantee).

*Mostly cheap:* everything downstream of a failure is by definition waiting on it → almost all `PENDING` → free to cancel + recreate. The only real re-work is the failed graph itself.

### Repair flow
```
on NODE_FAILED(f):
    cone = computeCone(f)
    if cone overlaps an in-flight/queued repair's cone: merge into one demand   # cone coalescing
    if any graph in cone is live-owned:
        queue REPAIR until ALL owners in the cone release (go dormant)          # generalized queue-against-owner
    else:
        cancel every node in every graph of the cone (batch CANCELLED facts)
        dispatch ONE repair planner scoped to the cone (REPAIR jumps the queue)
        # planner reads workspace: REUSES surviving upstream completed results (outside cone),
        # re-creates the failed work + its consumers in fresh graph(s), correctly wired
```
**Degenerate case:** no downstream consumers → cone = {failed graph} → exactly v0.6 single-graph repair. Strict generalization.

**Granularity is the planner's lever:** a `search→fetch→extract` chain as one graph repairs coarsely (a fetch failure re-runs search — safe, idempotent); split into separate graphs to repair finely. Chosen by parent assignment; runtime stays dumb.

---

## Planner lifecycle & dispatch

**A planner is just a node.** No standing planner; one exists only because something *demanded* planning.

**Two ways, one path:** every spawn goes through `NEED_PLANNER` → the dispatcher (so all get coalescing, priority, fleet-readiness). Continuation is expressed by placing an **ExpansionPoint** (not a directly-emitted planner node).

**Concurrency safety** = serializer atomicity + write-locality over owned graphs ⇒ planners run concurrently over disjoint graphs with no lock.

**Dispatch rules (mechanical — who/where, never what):**
- **One owner per region** — a demand for a live-owned region is **queued against the owner** (fires on release), never given a rival. For REPAIR this generalizes to *all* cone graphs (wait until every cone owner is dormant).
- **Cone coalescing** — overlapping repair cones merge into a single repair demand.
- **Repair preempts expansion** — **dispatch-queue priority only**: under bounded capacity, REPAIR demands take the next freed slot ahead of EXPANSION/BOOTSTRAP. **Never interrupts/pauses/stacks a running planner.** (MVP's spawn is unbounded → only bites under RFC-006.)

**Repair during active expansion (resolved, now cone-aware):** a `NODE_FAILED` whose cone includes live-owned graphs → the REPAIR waits until all those owners complete (regions dormant), then cancels the cone and dispatches one repair planner. No suspend/resume (assumption #3); healthy expansions are re-emitted by the repair planner reading the workspace — no tagging channel.

---

## Event protocol — two disjoint vocabularies

One log, one serializer, two producers that never write the same event types.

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
**Facts in, intent out, runtime stays dumb.** Nodes never emit events — they produce results; the runtime derives demands from outcomes.

---

## Reactive scheduler (single serialized event loop)

Pure projections: `graphs`, `owners` (graphId→{plannerId, live?}), `revDeps` (consumer index, for cones), `remainingDeps`, `triggers` (eventKey=`(eventType,nodeId)`, no predicates), `pendingDemands`.

```
on event E (serialized, appended, then notify() → Dashboard):

  workspace empty AND nothing schedulable: executor emits NEED_PLANNER{BOOTSTRAP}

  NEED_PLANNER{reason, scope}:
      if scope (any graph) has a LIVE owner: queue against region(s)        # one-owner / cone wait
      else: dispatch planner scoped to scope (mint graph(s) as needed); mark owners live
            (REPAIR jumps the queue)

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
      cone = computeCone(x) via revDeps                                      # set of whole graphs
      merge with overlapping in-flight repair cones
      if any cone graph live-owned: queue REPAIR until all release
      else: cancel all cone nodes; emit NEED_PLANNER{REPAIR, scope=cone}
      notify Narrator + Dashboard

dispatch(n): mark RUNNING, run forward() on async pool
on return: enqueue NODE_COMPLETE | on throw: enqueue NODE_FAILED
```

A Planner's `emit()` feeds the same inbound queue → mutations apply (and dependents dispatch) *while it runs*, concurrently with other graph-owning planners. **Single event loop is load-bearing:** register-then-fire, dispatch-then-own, queue-against-live-owner, and cone-cancel are race-free only because one serializer totally orders all events.

---

## Repair (MVP — no compensation)

`NODE_FAILED → cone → NEED_PLANNER{REPAIR}`; cancellation is mechanical & whole-graph over the cone. The replacement planner roots fresh graph(s), reuses surviving upstream results (outside the cone), and re-emits the failed work + its consumers correctly wired. Repair = *stop the invalidated cone, discard it, re-plan it.*

---

## Live Dashboard (read-only)

Just another `*` subscriber on the event bus (Narrator-class). Serializer's in-order `notify(event)` hook → **SSE** (`GET /events`, `text/event-stream`; one-way + auto-reconnect; maps 1:1 to Postgres `LISTEN/NOTIFY` later). On connect: replay log then stream live → late joiners never desync; browser folds the same stream → faithful projection. **View:** graphs as boxes; nodes colored by status (PENDING grey / RUNNING blue-pulse / COMPLETE green / FAILED red / CANCELLED struck-through); dep edges as arrows (cross-graph dashed); ExpansionPoints distinct; a repair visibly **strikes through the whole cone** while fresh graphs bloom. Side panel tails Narrator + raw log. Static HTML + vanilla JS (or tiny D3/Cytoscape) + SSE; no build step.

---

## Showcase deliverable — Live Deep Research Agent

Read-only/idempotent tools, exercises every claim visually, ships a cited report.
1. Question → empty workspace → `NEED_PLANNER{BOOTSTRAP}` → seed planner.
2. Seed planner fans out N **parallel sub-question graphs** (`web_search`→`fetch`→`extract`, each its own owned graph) + places **ExpansionPoint** sentinels on leaves.
3. Results land → ExpansionPoints complete → `NEED_PLANNER{EXPANSION}` → expansion planners root **new owned subgraphs** of follow-ups *while earlier work runs* (overlap + concurrent planners, on screen).
4. Dead link → `NODE_FAILED` → cone (that search graph + the synthesis graph that depends on it; other searches untouched) → **live repair** re-plans the cone (self-healing, on screen).
5. **Narrator** streams a running narrative.
6. Final **synthesis** node (cross-graph deps on findings) emits a **cited report**.

**Wow moment:** type a question, *watch a research tree bloom, branch, run in parallel, and heal an invalidated cone live* — then get a cited report. **Backup:** read-only codebase auditor.

---

## Acceptance tests (met iff all 15 pass)

1. **Streaming plan** — Planner streams `ADD_NODE`/`ADD_EDGE`; events apply incrementally.
2. **Overlap (core)** — A tool node begins `forward()` before its planner's `forward()` returns.
3. **Reactive dispatch** — A node dispatches as a direct reaction to its last dep's `NODE_COMPLETE`, no full scan.
4. **Derived graphs** — Parentless `ADD_NODE`→one `GRAPH_CREATED`; child inherits; cross-graph dep edge does not merge.
5. **Bootstrap via demand** — Empty workspace → executor emits `NEED_PLANNER{BOOTSTRAP}` → seed planner.
6. **Expansion via sentinel** — ExpansionPoint completion makes the *runtime* emit `NEED_PLANNER{EXPANSION}`; node emits nothing.
7. **Concurrent planners / ownership guard** — Disjoint-graph planners run concurrently; write to a non-owned graph is rejected.
8. **One owner per region** — A demand for a live-owned region is queued against the owner; dispatches after it goes dormant.
9. **Repair during active expansion** — `NODE_FAILED` whose cone is live-owned does not spawn a rival/interrupt; repair runs after all cone owners release.
10. **Cone scope** — A failure with cross-graph downstream consumers cancels exactly {failed graph ∪ downstream graphs}; an independent graph not downstream is **untouched**.
11. **Cone degenerate** — A failure with no downstream consumers yields cone = {failed graph} (single-graph repair).
12. **Upstream reuse** — Repair reuses surviving upstream COMPLETE results (outside the cone); they are not re-run.
13. **Cone coalescing** — Two failures with overlapping cones merge into a single repair planner, not two.
14. **Replay** — Replay from empty; workspace, graph set, ownership map, trigger map identical.
15. **Showcase + dashboard** — Deep Research: question → live tree → ≥1 visible cone repair → cited report, watched live (browser projection matches runtime).

---

## Build notes

- **Thinnest stack:** in-memory workspace + log behind one event loop/actor; async executor pool; 4 node types; `revDeps` consumer index for cones; flat-file append-only log; SSE endpoint + static dashboard. No DB, no build step. (Phase 2 = durable log + `LISTEN/NOTIFY`; RFC-006 = fleet.)
- **Determinism:** runtime determinism = replaying the **event log** reproduces state (incl. cones, dashboard). Planners are non-deterministic & not resumable — log of intent + facts is the source of truth; never re-run planners. Completion ordering is recorded truth.
- **Projections derived, never primary:** `graphs`, `owners`, `revDeps`, `remainingDeps`, `triggers`, `pendingDemands`, browser view all rebuild by folding the log.
- **Termination guard:** cap total events / `NEED_PLANNER` re-spawns per region to prevent infinite re-plan loops.

---

## Future work (out of MVP)

- **RFC-006: Planner Fleets** — bounded pool, triage classes, specialized planner types, cooperative planner abort (low-latency repair), **partial (sub-graph) repair** (cancel only the failed sub-tree, not the whole cone graph), **logical-dep reconnection** (decentralized per-region repair without cone-scoping).
- Conditional DAGs (predicate triggers), nested planners, `backward()`/compensation, durable/distributed runtime, human-in-the-loop nodes.

---

*Validate items 2, 3, 5, 9, 10 first — streaming overlap, reactive dispatch, demand-bootstrap, repair-during-expansion, and cone scope are the architecture. Everything else is plumbing or hardening.*
