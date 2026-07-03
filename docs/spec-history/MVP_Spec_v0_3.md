# Workspace Runtime — MVP Spec v0.3

**Goal:** Validate the core mechanism — a planner that *streams* mutations into a *live* workspace while execution runs concurrently, with in-place re-planning (repair) and deterministic replay — driven by a single **reactive event log**. Nothing else.

**The one claim this MVP exists to prove:** a node can begin executing *before the planner has finished planning*, and re-planning *patches the live graph* instead of rebuilding it. If that works, the architecture is validated.

**v0.3 change:** graph is no longer a first-class writable object. `ADD_GRAPH`/`DELETE_GRAPH` are removed from intent; graph lifecycle is now **derived** and recorded as *fact* events (`GRAPH_CREATED`, `GRAPH_COMPLETE`). Membership is fixed at node-creation time by parent. (v0.2 introduced the reactive event-driven scheduler + facts/intent split.)

---

## Scope

**In:** single in-memory workspace, single serialized event loop, streaming planner, reactive event-driven scheduler, parallel multi-graph execution, repair-by-replan, append-only event log + replay.

**Out (explicitly deferred):** `backward()` / compensation, side-effecting & irreversible tools, cooperative cancellation of side effects, durable/DB persistence, nested planners, **predicate/conditional triggers in the scheduler**, distributed scheduling, human-in-the-loop, auth, retries.

**Load-bearing MVP assumptions:**
1. All tool nodes are **side-effect-free or idempotent** (reads, search, pure compute, LLM calls). "Cancel a node" = *abandon it and discard its result* — no revert. This is what makes dropping `backward()` honest.
2. **Conditions live inside nodes, not in the scheduler.** Any branching/predicate logic is buried inside a node's `forward()` (opaque to the runtime). The scheduler matches triggers only on event-type + node-id. Predicate-based triggers are deferred to the Conditional DAGs work.

---

## Core objects

- **Workspace** — the canonical state. Holds N graphs + the event log. Mutated only by folding the log.
- **Graph** — a *derived* grouping of nodes, never written directly. Identity is minted by the runtime; lifecycle (`GRAPH_CREATED`/`GRAPH_COMPLETE`) is recorded as facts. Used for parallel scheduling and repair granularity.
- **Node** — the only executable primitive. Has a type, inputs, deps, an immutable `graphId`, status. May contain arbitrary internal logic (including conditionals).
- **Event log** — single append-only ordered stream of all events. The workspace, graph set, and trigger map are all pure folds/projections of it.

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

A dependency edge **may cross graphs** and does **not** merge them. Graph membership is therefore *not* connected-component over data edges — it is purely the parent axis. This keeps "independent graphs run in parallel" well-defined even when they share data dependencies.

---

## Event protocol — two disjoint vocabularies

One log, one serializer, **two producers that never write the same event types.** Single-writer guarantee = "one serializer, disjoint producers."

**Intent mutations — emitted only by Planner nodes** (change the plan):
```
ADD_NODE     {nodeId, parent?, type, inputs, deps[]}   // parent? decides graph membership
UPDATE_NODE  {nodeId, fields}
DELETE_NODE  {nodeId}
ADD_EDGE     {from, to}
DELETE_EDGE  {from, to}
```
*(`ADD_GRAPH`/`DELETE_GRAPH` removed — graph lifecycle is derived, see facts below.)*

**Fact events — emitted only by the scheduler/runtime** (record what happened):
```
GRAPH_CREATED  {graphId}            // minted when a parentless node is added
NODE_COMPLETE  {nodeId, result}
NODE_FAILED    {nodeId, error}
GRAPH_COMPLETE {graphId}            // all member nodes terminal
```

The scheduler records *that* something happened; it must **never** decide *what to do* about it. Reaction is always a planner emitting intent in response to a fact. **Facts in, intent out, runtime stays dumb.** (Exception: the mechanical repair cancel below — voiding a failed attempt, not choosing new work.)

---

## Reactive scheduler (single serialized event loop)

One event loop owns the log and applies events in total order. No shared mutable state outside it. Projections, all rebuilt purely from the log:

- `graphs: Map<graphId → set<nodeId>>` — derived membership.
- `remainingDeps: Map<nodeId → int>` — unmet dependency count per node.
- `triggers: Map<eventKey → set<actionId>>` — who waits on what. `eventKey` is `(eventType, nodeId)` only — **no predicates**.

```
on event E (applied in serialized order, appended to log):

  case ADD_NODE n:
      if n.parent present: n.graphId = graphOf(n.parent)
      else:                n.graphId = mint(); emit GRAPH_CREATED
      graphs[n.graphId].add(n)
      remainingDeps[n] = count(n.deps)
      register n under triggers for each dep's NODE_COMPLETE
      if remainingDeps[n] == 0: dispatch(n)        // ready immediately

  case NODE_COMPLETE x:
      for d in triggers[(NODE_COMPLETE, x)]:
          if --remainingDeps[d] == 0: dispatch(d)
      if all nodes in graphs[x.graphId] terminal: emit GRAPH_COMPLETE
      notify Narrator subscribers

  case NODE_FAILED x:
      fire built-in repair trigger (see Repair)
      notify Narrator subscribers

dispatch(n):  mark RUNNING, run forward() on async executor pool
on forward() return:  enqueue NODE_COMPLETE     (scheduler-emitted fact)
on forward() throw:   enqueue NODE_FAILED        (scheduler-emitted fact)
```

Scheduling is **workspace-wide**: ready nodes across *all* graphs run concurrently (bounded pool). A Planner's `emit()` feeds the same inbound event queue, so its mutations are applied — and dependent nodes dispatched — *while the planner is still running*.

**Built-in triggers (MVP) — the only three, all event-type+id matching, no predicates:**
1. dependency-readiness (auto-derived from `deps[]`)
2. `NODE_FAILED → repair`
3. `* → Narrator`

**Why the single event loop is load-bearing:** the reactive model is race-free only because one serializer applies `ADD_NODE` (registers the waiter) and `NODE_COMPLETE` (fires it) in a total order. No locks, no lost-wakeups — by construction.

---

## Repair (MVP — no compensation)

Triggered reactively by `NODE_FAILED`. The graph-level cancel is **mechanical runtime work** (voiding a failed attempt), not a planner decision:

1. Runtime resolves the failed node's planner graph and marks every member node `CANCELLED` (a batch of fact events; results discarded — safe by assumption #1). The planner never enumerates nodes to delete.
2. Runtime inserts a **replacement Planner node** (parentless → new graph) with the current workspace as input.
3. It runs immediately and streams intent mutations into the **existing** workspace (delete obsolete nodes, add replacements).

No reverse-dependency ordering, no compensation wavefront. Repair = *stop, discard, re-plan.*

---

## Acceptance tests (the spec is met iff all 7 pass)

1. **Streaming plan** — Planner streams `ADD_NODE`/`ADD_EDGE` into an empty workspace; events apply incrementally.
2. **Overlap (the core claim)** — A tool node begins `forward()` **before the planner's `forward()` has returned**. Assert via timestamps: node start < planner completion. *If execution waits for the full plan, the MVP has failed even if everything else works.*
3. **Reactive dispatch** — A node is dispatched as a *direct reaction* to its last dependency's `NODE_COMPLETE`, with no full-workspace scan (assert the handler touches only the completed node's dependents).
4. **Derived graphs** — A parentless `ADD_NODE` emits exactly one `GRAPH_CREATED`; a child `ADD_NODE` emits none and inherits the parent's graphId; a cross-graph dependency edge does **not** merge two graphs.
5. **Parallelism** — Two independent graphs in one workspace run concurrently (overlapping RUNNING intervals).
6. **In-place repair** — Force a `NODE_FAILED`; assert the runtime cancels the whole failed planner graph (member nodes → `CANCELLED`), a replacement planner is inserted, and existing unaffected nodes are *not* re-created.
7. **Replay** — Replay the event log from empty; resulting workspace state, graph set, and trigger map are identical to the original (all pure projections of the log).

---

## Build notes

- **Thinnest stack:** in-memory workspace + log behind one event loop/actor; async executor pool for tool nodes; 3 node types; append-only log to a flat file. No DB, no durable substrate (phase 2).
- **Determinism caveat:** the *runtime* is deterministic = replaying the **event log** reproduces state. Planners (LLMs) are not deterministic — so the log of planner intent + scheduler facts is the source of truth for replay, **not** re-running planners. Completion *ordering* is itself recorded truth in the log.
- **Projections are derived, never primary:** `graphs`, `remainingDeps`, and `triggers` must be rebuildable purely by folding the log, so replay reconstructs them for free.
- **Termination guard:** cap total events / planner re-spawns per workspace to prevent infinite re-plan loops (no convergence criterion exists yet).

---

*Validate items 2, 3, and 6 first — streaming overlap, reactive dispatch, and in-place repair are the architecture. Everything else is plumbing or hardening.*
