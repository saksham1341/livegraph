# Workspace Runtime — MVP Spec v0.1

**Goal:** Validate the core mechanism — a planner that *streams* mutations into a *live* workspace while execution runs concurrently, with in-place re-planning (repair) and deterministic replay. Nothing else.

**The one claim this MVP exists to prove:** a node can begin executing *before the planner has finished planning*, and re-planning *patches the live graph* instead of rebuilding it. If that works, the architecture is validated.

---

## Scope

**In:** single in-memory workspace, single writer, streaming planner, dependency-driven scheduler, parallel multi-graph execution, repair-by-replan, append-only mutation log + replay.

**Out (explicitly deferred):** `backward()` / compensation, side-effecting & irreversible tools, cooperative cancellation of side effects, durable/DB persistence, nested planners, conditional DAGs, distributed scheduling, human-in-the-loop, auth, retries.

**Load-bearing MVP assumption:** all tool nodes are **side-effect-free or idempotent** (reads, search, pure compute, LLM calls). Therefore "cancel a node" = *abandon it and discard its result* — no revert required. This is what makes dropping `backward()` honest.

---

## Core objects

- **Workspace** — the canonical state. Holds N graphs + the mutation log. Mutated only via the log.
- **Graph** — an execution context (set of nodes + edges). A node emitted with no parent starts a new graph (parallel, fire-and-forget). A planner-owned node stays in the planner's graph (sequenced).
- **Node** — the only executable primitive. Has a type, inputs, deps, status.

### Node contract (MVP — no `backward()`)
```
type NodeType = "Planner" | "Tool" | "Narrator"
status: PENDING -> RUNNING -> COMPLETE | FAILED | CANCELLED

async forward(ctx) -> result        // the only method nodes implement in MVP
// ctx exposes: inputs, dependency results, and (planner only) emit(mutation)
```
Pure/read-only by contract. No `backward()`. A `CANCELLED` node's result is discarded.

---

## Mutation protocol

The planner is the **only writer**. Each mutation is one log entry, applied atomically by the single writer.

```
ADD_GRAPH      {graphId}
DELETE_GRAPH   {graphId}
ADD_NODE       {nodeId, graphId, type, inputs, deps[]}
UPDATE_NODE    {nodeId, fields}
DELETE_NODE    {nodeId}
ADD_EDGE       {from, to}
DELETE_EDGE    {from, to}
NODE_COMPLETE  {nodeId, result}     // emitted by runtime when a node's forward() returns
GRAPH_COMPLETE {graphId}
```

Planners emit `ADD_*` / `DELETE_*`. The runtime emits `NODE_COMPLETE` / `GRAPH_COMPLETE`. Every applied mutation is appended to the log in apply-order.

---

## Scheduler loop (single writer)

One serialized event loop owns the workspace. No shared mutable state outside it.

```
loop:
  drain inbound mutations -> apply atomically -> append to log
  for each node in workspace where status == PENDING:
      if all deps satisfied AND all deps' NODE_COMPLETE received:
          mark RUNNING, dispatch forward() to async executor
  on forward() return:  enqueue NODE_COMPLETE mutation
  on forward() throw:   mark FAILED -> trigger repair
```

Scheduling is **workspace-wide**: eligible nodes across *all* graphs run concurrently (bounded executor pool). Planner `forward()` runs like any node but its `emit()` feeds the inbound mutation queue — so its mutations are scheduled *while it is still running*.

---

## Repair (MVP — no compensation)

On a `FAILED` node (or planner-declared unexpected outcome):

1. Cancel the active planner graph; mark its in-flight nodes `CANCELLED` (discard results — safe by the idempotent-tools assumption).
2. Insert a **replacement Planner node** with the current workspace as input.
3. It runs immediately and streams mutations into the **existing** workspace (delete obsolete nodes, add replacements).

No reverse-dependency ordering, no compensation wavefront. Repair = *stop, discard, re-plan.*

---

## Acceptance tests (the spec is met iff all 5 pass)

1. **Streaming plan** — Planner streams `ADD_NODE`/`ADD_EDGE`/`NODE_COMPLETE` into an empty workspace; mutations apply incrementally.
2. **Overlap (the core claim)** — A tool node begins `forward()` **before the planner's `forward()` has returned**. Assert via timestamps: node start < planner completion. *If execution waits for the full plan, the MVP has failed even if everything else works.*
3. **Parallelism** — Two independent graphs in one workspace run concurrently (overlapping RUNNING intervals).
4. **In-place repair** — Force a `FAILED` node; assert the planner graph is cancelled and a replacement planner patches the live workspace (existing unaffected nodes are *not* re-created).
5. **Replay** — Persist the mutation log; replay from empty; resulting workspace state is byte-identical to the original.

---

## Build notes

- **Thinnest stack:** in-memory workspace behind one event loop/actor; async executor pool for tool nodes; 3 node types; append-only mutation log to a flat file. No DB, no durable substrate (phase 2).
- **Determinism caveat:** the *runtime* is deterministic = replaying the **mutation log** reproduces state. Planners (LLMs) are not deterministic — so the log of *planner outputs* is the source of truth for replay, **not** re-running the planner.
- **Termination guard:** cap total mutations / planner re-spawns per workspace to prevent infinite re-plan loops (no convergence criterion exists yet).

---

*Validate items 2 and 4 first — they are the architecture. Everything else is plumbing or hardening.*
