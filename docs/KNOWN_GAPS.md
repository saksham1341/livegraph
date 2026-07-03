# Known Gaps & Deferred Seams — Workspace Runtime

Status after **Plan 1 (core)** + **Plan 2 (LLM planner)** + **Plan 3 (dashboard)**. Suite: 55 tests green. Nothing here is a reachable bug in the tested surface; these are conscious deferrals with their fix location.

## Closed in Plan 2 (LLM planner)
- **#1 graph auto-minting on parentless emit** — CLOSED (`_planner_add_node` mints graph + `GraphCreated`, self-admits).
- **#2 write-locality on all intent mutations** — CLOSED (`_admit` guards all five intent types; planners today only add nodes, so the Update/Delete/Edge branches are defensive).
- **#3 survivor reuse by repair** — CLOSED (repair `_planner_view` exposes cone + surviving COMPLETE results; repair planner deps on survivor ids).
- **Dangling planner ref → silent stall** — CLOSED (whole-batch ref validation before emit; bad ref fails the planner cleanly → repair).

## Closed in Plan 3 (dashboard)
- **`GRAPH_COMPLETE` emission** (was the Plan-3 prerequisite) — CLOSED. Emitted once per graph when all its nodes reach terminal (COMPLETE/FAILED/CANCELLED); observability only (`apply` is a no-op, replay unaffected).
- **Subscriber isolation** — HARDENED. `run_until_idle` wraps each subscriber callback in try/except, so an observer (dashboard/narrator) can never crash the runtime — the "observation-only" guarantee is now enforced, not just conventional.

## Acceptable-for-now (latent / by design) — revisit if the path is used
- **DashboardHub unbounded per-subscriber queue + unbounded replay buffer** — fine for the localhost demo (hundreds–low-thousands of events, socket drains fast); for a long-running production observability layer, bound the queue and use a ring buffer / per-graph compaction for the replay buffer. Safe to bound the queue now that subscriber dispatch is isolated (a `QueueFull` on `put_nowait` is caught and dropped rather than crashing the loop).
- **`DeleteEdge`/`DeleteNode` non-reversing folds** — unreachable (no producer; planners have no delete API). Fix before edge/node deletion is used.
- **`UpdateNode` unguarded `setattr`** — the loop uses it only for `status`.
- **Cone coalescing is queue-time only** — a dormant-owner first failure executes immediately; a second overlapping failure spawns a second repair. Typical (both-while-live) path is tested.
- **Repair liveness-gate asymmetry** — `_handle_failure` gates on the failed node's own graph; `_drain_pending` on the whole cone. Bounded blast radius.
- **`workspace_state_signature` omits `deps`/`inputs`** — pure folds of the same log; replay can't diverge on them.
- **`alloc_graph`/`alloc_node` can collide with test-supplied ids** — test artifact; real usage flows all ids through `alloc_*`.
- **`_pending_graph` never pruned** — memory only; monotonic ids.
- **EXPANSION convergence relies on the model honoring "bounded"** — backstopped by `max_events` (raises loudly), not silently.
- **`_maybe_graph_complete` assumes graphs are append-closed once terminal** — a graph never re-emits `GRAPH_COMPLETE`. True today (repairs root new graphs, never re-add into a completed graph).

## Remaining follow-on
- **Plan 4 — Deep Research showcase:** real `web_search`/`fetch`/`extract` tools + a research planner prompt + entrypoint (turns `scripts/run_dashboard.py --real` and `scripts/smoke_planner.py` into a real end-to-end research demo). This is the last piece to make the `--real` dashboard do actual web research instead of echo-stub tools.

## Larger deferred work
- **RFC-006 Planner Fleets** — bounded pool, triage classes, specialized planner types, cooperative abort, partial (sub-graph) repair, logical-dep reconnection.
- **Live self-repair** — feed `NODE_FAILED` to the live owning planner so it adapts in-flight.
- Conditional DAGs (predicate triggers), nested planners, `backward()`/compensation, durable/distributed runtime, human-in-the-loop nodes.
