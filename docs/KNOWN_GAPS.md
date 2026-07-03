# Known Gaps & Deferred Seams — Workspace Runtime Core

Recorded from the whole-branch review of the MVP core (commits `2e5e596..` on `master`). The core is spec-faithful and 33→35 tests green; these are conscious deferrals, not silent omissions. Nothing here is a reachable bug in the core's stub-planner surface.

## Prerequisites for Plan 2 (LLM Planner) — MUST address there

The core uses stub planners that pass explicit `graph_id`s and emit only `ADD_NODE`. A real planner will immediately hit two seams that are absent today:

1. **Runtime graph auto-minting on parentless emit** (spec §5/§8).
   `workspace.apply()`'s `AddNode` case trusts the event's `graph_id`; it never mints a graph or emits `GraphCreated`, and never registers an owner. The only owned-graph creator is `loop.dispatch_planner` (which pre-submits `GraphCreated`). So a planner emitting a *parentless* `ADD_NODE` to root a new owned sub-question graph would create a graph with **no owner entry** → write-locality is then unenforceable on it (`_admit` admits when `owners.get(gid) is None`).
   **Fix in Plan 2:** on a parentless emit, the runtime mints `graph_id`, emits `GraphCreated(gid, owner=emitting_planner)`, then applies the node. (Acceptance test 4's "parentless → one GRAPH_CREATED" derivation becomes real here; today tests pre-apply `GraphCreated` manually.)

2. **Write-locality guard covers only `AddNode`** (spec §5).
   `loop._admit` guards `AddNode` only; `UpdateNode`/`DeleteNode`/`AddEdge`/`DeleteEdge` from a planner into a foreign graph would be admitted. (The loop's own status `UpdateNode` carries `emitter=None` and is correctly exempt.)
   **Fix in Plan 2:** extend `_admit` to every intent mutation, resolving each event's target graph (via `node_id`/`to`) and checking ownership.

3. **Survivor *reuse* by repair is not demonstrated end-to-end** (spec §7 headline).
   Repair currently dispatches a `ScriptedPlanner` with an *empty* script (a script is filled only for `BOOTSTRAP`), and `_make_ctx` exposes only own-dep results — so a repair planner has no channel to read arbitrary surviving results. Survival of upstream/independent nodes IS tested (acc 11/12); *reuse* requires the real planner reading the workspace. Plan 2 gives the repair planner a workspace view + a repair script.

## Prerequisite for Plan 3 (Dashboard)

4. **`GRAPH_COMPLETE` is never emitted** (spec §8).
   `GraphComplete` is defined with a no-op apply-case but the loop never emits it when a graph's nodes all reach terminal. Not covered by any acceptance test (observability-only), so acceptable for the core — but the dashboard will want it for "graph done" rendering.
   **Fix in Plan 3:** in the `NodeComplete`/terminal path, emit `GraphComplete(graph_id)` when all nodes in that graph are terminal.

## Acceptable-for-MVP (latent, unreachable in core) — revisit if/when the path is used

- **`DeleteEdge` / `DeleteNode` are non-reversing / incomplete.** `DeleteEdge` only discards from `rev_deps[frm]`, leaving `nodes[to].deps` and `remaining_deps[to]` stale; `DeleteNode` leaves dangling `rev_deps`/`remaining_deps`/`deps` references. Truly unreachable — no core producer emits either. Fix before edge/node deletion is ever used.
- **`UpdateNode` unguarded `setattr`.** Sets arbitrary fields without recomputing derived state. The loop uses it only for `{status}`; compounds seam #2 (also skips write-locality).
- **Cone coalescing is queue-time only.** Two overlapping failures coalesce only if the first was queued (owner live). If the first fires with a dormant owner, `_execute_repair` runs immediately and a second overlapping failure spawns a second repair. Spec §7 says "in-flight/queued"; the in-flight half isn't handled. Typical path (both while owner live) is covered by `test_overlapping_cones_coalesce_into_one_repair`.
- **Repair liveness-gate asymmetry.** `_handle_failure` gates on `owner(graph_of(f))` only (spec §7 literal), while `_drain_pending` uses whole-cone liveness. For a cross-graph cone where `f`'s graph is dormant but a downstream cone node's graph is still live, repair executes and cancels that node mid-flight. Blast radius is bounded (a later dependent just never dispatches; repair re-creates into a fresh graph, no foreign write). Add a comment noting the two checks intentionally differ; reconsider with partial repair.
- **`workspace_state_signature` omits `deps`/`inputs`.** Both are pure folds of the same log, so replay reproduces them identically and the signature can't diverge on them — slightly weakens acceptance-16 as a *guard* but not the invariant.
- **`alloc_graph`/`alloc_node` can collide with test-supplied ids.** Test artifact only; real usage flows all ids through `alloc_*`. Bootstrap only fires on empty ws + empty inbox, so no live collision.
