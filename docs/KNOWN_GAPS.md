# Known Gaps & Deferred Seams — Workspace Runtime

Status after **Plan 1 (core)** + **Plan 2 (LLM planner)**. Suite: 47 tests green. Nothing here is a reachable bug in the tested surface; these are conscious deferrals with their fix location.

## Closed in Plan 2 (LLM planner)

- **#1 Runtime graph auto-minting on parentless emit** — CLOSED. `EventLoop._planner_add_node` mints a graph + `GraphCreated(gid, owner=planner)` before the `AddNode`, so a planner-rooted new graph is owned and self-admits.
- **#2 Write-locality on all intent mutations** — CLOSED. `_admit` now guards `AddNode`/`UpdateNode`/`DeleteNode`/`AddEdge`/`DeleteEdge` (emitter-None runtime facts exempt). (Only `add_node`/`add_expansion_point` are exposed to planners today, so the Update/Delete/Edge branches are defensive — exercised by direct-submit tests, not yet by a planner path.)
- **#3 Survivor reuse by repair** — CLOSED. Repair `_planner_view` exposes the cancelled cone + surviving (depended-on ∧ outside-cone ∧ COMPLETE) results; the repair planner deps on survivor real ids (validated, pass-through).
- **Dangling planner ref → silent stall** — CLOSED (429bae4). A planner batch ref (dep/parent/watch) to an unknown id is validated before emit; a bad ref fails the planner cleanly → repair, instead of stalling a node at PENDING forever.

## Prerequisite for Plan 3 (Dashboard)

- **`GRAPH_COMPLETE` is never emitted** (spec §8). Defined with a no-op apply-case but the loop never emits it when a graph's nodes all reach terminal. Not covered by any acceptance test (observability-only). **Fix in Plan 3** (the dashboard wants it for "graph done" rendering): in the terminal path, emit `GraphComplete(graph_id)` when all nodes in that graph are terminal.

## Acceptable-for-now (latent / by design) — revisit if the path is used

- **`DeleteEdge` / `DeleteNode` non-reversing folds** — unreachable (no producer emits them, and planners have no delete API). Fix before edge/node deletion is ever used.
- **`UpdateNode` unguarded `setattr`** — the loop uses it only for `status`.
- **Cone coalescing is queue-time only** — two overlapping failures coalesce only if the first was queued (live owner); a dormant-owner first failure executes immediately, so a second overlapping failure spawns a second repair. Typical (both-while-live) path is tested.
- **Repair liveness-gate asymmetry** — `_handle_failure` gates on the failed node's own graph; `_drain_pending` on the whole cone. Bounded blast radius; reconsider with partial repair.
- **`workspace_state_signature` omits `deps`/`inputs`** — pure folds of the same log; replay can't diverge on them.
- **`alloc_graph`/`alloc_node` can collide with test-supplied ids** — test artifact; real usage flows all ids through `alloc_*`.
- **`_pending_graph` never pruned** (Plan 2) — memory only; node ids are monotonic so no correctness issue.
- **EXPANSION convergence relies on the model honoring "bounded"** (Plan 2) — an ever-expanding planner is backstopped by `max_events` (raises loudly), not silently. Real termination pressure is a planner-prompt/fleet concern (RFC-006).

## Larger deferred work
- **RFC-006 Planner Fleets** — bounded pool, triage classes, specialized planner types, cooperative abort, partial (sub-graph) repair, logical-dep reconnection.
- **Live self-repair** — feed `NODE_FAILED` to the live owning planner so it adapts in-flight.
- Conditional DAGs (predicate triggers), nested planners, `backward()`/compensation, durable/distributed runtime, human-in-the-loop nodes.
