# Workspace Runtime — MVP Spec v0.2

**Goal:** Validate the core mechanism — a planner that *streams* mutations into a *live* workspace while execution runs concurrently, with in-place re-planning (repair) and deterministic replay — driven by a single **reactive event log**. Nothing else.

**The one claim this MVP exists to prove:** a node can begin executing *before the planner has finished planning*, and re-planning *patches the live graph* instead of rebuilding it. If that works, the architecture is validated.

**v0.2 change:** the scheduler is now **event-reactive** (not poll-based). All state changes — structural *and* lifecycle — are events on one log. The scheduler reacts to events via a derived trigger map instead of scanning nodes each tick.

---

## Scope

**In:** single in-memory workspace, single serialized event loop, streaming planner, reactive event-driven scheduler, parallel multi-graph execution, repair-by-replan, append-only event log + replay.

**Out (explicitly deferred):** `backward()` / compensation, side-effecting & irreversible tools, cooperative cancellation of side effects, durable/DB persistence, nested planners, **predicate/conditional triggers in the scheduler**, distributed scheduling, human-in-the-loop, auth, retries.

**Load-bearing MVP assumptions:**
1. All tool nodes are **side-effect-free or idempotent** (reads, search, pure compute, LLM calls). "Cancel a node" = *abandon it and discard its result* — no revert. This is what makes dropping `backward()` honest.
2. **Conditions live inside nodes, not in the scheduler.** Any branching/predicate logic is buried inside a node's `forward()` (opaque to the runtime). The scheduler matches triggers only on event-type + node-id. This keeps the runtime free of a rules engine; predicate-based triggers are deferred to the Conditional DAGs work.

---

## Core objects

- **Workspace** — the canonical state. Holds N graphs + the event log. Mutated only by folding the log.
- **Graph** — an execution context (nodes + edges). A node emitted with no parent starts a new graph (parallel, fire-and-forget). A planner-owned node stays in the planner's graph (sequenced).
- **Node** — the only executable primitive. Has a type, inputs, deps, status. May contain arbitrary internal logic (including conditionals).
- **Event log** — single append-only ordered stream of all events. The workspace is a pure fold of it. The trigger map is a pure projection of it.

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

## Event protocol — two disjoint vocabularies

One log, one serializer, **two producers that never write the same event types.** This preserves the single-writer guarantee as "one serializer, disjoint producers."

**Intent mutations — emitted only by Planner nodes** (change the plan):
```
ADD_GRAPH     {graphId}
DELETE_GRAPH  {graphId}
ADD_NODE      {nodeId, graphId, type, inputs, deps[]}
UPDATE_NODE   {nodeId, fields}
DELETE_NODE   {nodeId}
ADD_EDGE      {from, to}
DELETE_EDGE   {from, to}
```

**Fact events — emitted only by the scheduler/runtime** (record what happened):
```
NODE_COMPLETE  {nodeId, result}
NODE_FAILED    {nodeId, error}
GRAPH_COMPLETE {graphId}
```

The scheduler records *that* something happened; it must **never** decide *what to do* about it. Reaction is always a planner emitting intent in response to a fact. **Facts in, intent out, runtime stays dumb.**

---

## Reactive scheduler (single serialized event loop)

One event loop owns the log and applies events in total order. No shared mutable state outside it. Two derived projections, both rebuilt purely from the log:

- `remainingDeps: Map<nodeId → int>` — unmet dependency count per node.
- `triggers: Map<eventKey → set<actionId>>` — who is waiting on what. `eventKey` is `(eventType, nodeId)` only — **no predicates** (MVP assumption #2).

```
on event E (applied in serialized order, appended to log):

  case ADD_NODE n:
      remainingDeps[n] = count(n.deps)
      register n under triggers for each dep's NODE_COMPLETE
      if remainingDeps[n] == 0: dispatch(n)        // ready immediately

  case NODE_COMPLETE x:
      for d in triggers[(NODE_COMPLETE, x)]:
          if --remainingDeps[d] == 0: dispatch(d)
      notify Narrator subscribers

  case NODE_FAILED x:
      fire built-in trigger: spawn replacement Planner (repair)
      notify Narrator subscribers

dispatch(n):  mark RUNNING, run forward() on async executor pool
on forward() return:  enqueue NODE_COMPLETE     (scheduler-emitted fact)
on forward() throw:   enqueue NODE_FAILED        (scheduler-emitted fact)
```

Scheduling is **workspace-wide**: ready nodes across *all* graphs run concurrently (bounded pool). A Planner's `emit()` feeds the same inbound event queue, so its mutations are applied — and dependent nodes dispatched — *while the planner is still running*.

**Built-in triggers (MVP) — the only three, all event-type+id matching, no predicates:**
1. dependency-readiness (auto-derived from `deps[]`)
2. `NODE_FAILED → spawn repair Planner`
3. `* → Narrator`

**Why the single event loop is load-bearing:** the reactive model is race-free only because one serializer applies `ADD_NODE` (registers the waiter) and `NODE_COMPLETE` (fires it) in a total order. No locks, no lost-wakeups — by construction, not by convenience.

---

## Repair (MVP — no compensation)

Triggered reactively by `NODE_FAILED`:

1. Cancel the active planner graph; mark its in-flight nodes `CANCELLED` (discard results — safe by assumption #1).
2. Insert a **replacement Planner node** with the current workspace as input.
3. It runs immediately and streams intent mutations into the **existing** workspace (delete obsolete nodes, add replacements).

No reverse-dependency ordering, no compensation wavefront. Repair = *stop, discard, re-plan.*

---

## Acceptance tests (the spec is met iff all 6 pass)

1. **Streaming plan** — Planner streams `ADD_NODE`/`ADD_EDGE` into an empty workspace; events apply incrementally.
2. **Overlap (the core claim)** — A tool node begins `forward()` **before the planner's `forward()` has returned**. Assert via timestamps: node start < planner completion. *If execution waits for the full plan, the MVP has failed even if everything else works.*
3. **Reactive dispatch** — A node is dispatched as a *direct reaction* to its last dependency's `NODE_COMPLETE` event, with no full-workspace scan. (Assert via instrumentation: dispatch handler touches only the completed node's dependents.)
4. **Parallelism** — Two independent graphs in one workspace run concurrently (overlapping RUNNING intervals).
5. **In-place repair** — Force a `NODE_FAILED`; assert the `NODE_FAILED → repair Planner` trigger fires, the planner graph is cancelled, and a replacement planner patches the live workspace (existing unaffected nodes are *not* re-created).
6. **Replay** — Replay the event log from empty; resulting workspace state **and** trigger map are identical to the original. (Both are pure projections of the log.)

---

## Build notes

- **Thinnest stack:** in-memory workspace + log behind one event loop/actor; async executor pool for tool nodes; 3 node types; append-only log to a flat file. No DB, no durable substrate (phase 2).
- **Determinism caveat:** the *runtime* is deterministic = replaying the **event log** reproduces state. Planners (LLMs) are not deterministic — so the log of planner outputs + scheduler facts is the source of truth for replay, **not** re-running planners. Completion *ordering* (which async task finished first) is itself recorded truth in the log.
- **Projections are derived, never primary:** `remainingDeps` and `triggers` must be rebuildable purely by folding the log, so replay reconstructs them for free.
- **Termination guard:** cap total events / planner re-spawns per workspace to prevent infinite re-plan loops (no convergence criterion exists yet).

---

*Validate items 2, 3, and 5 first — streaming overlap, reactive dispatch, and in-place repair are the architecture. Everything else is plumbing or hardening.*
