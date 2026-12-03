# livegraph — Workspace Runtime

A runtime for AI agents where the plan is a **live, mutable graph**, not a static one.
Planners stream nodes into the workspace while those nodes are already running, and a
failure is fixed by patching the live graph in place rather than rebuilding it.

![A full run on the live dashboard: the graph streams in, a source fails, and the broken branch heals](docs/images/live-run.gif)

<sub>The built-in demo (`scripts/run_dashboard.py`), shown at real speed. No API key needed.</sub>

## What you are looking at

The dashboard is a read-only view of the runtime's event log, streamed to the browser
over SSE. Every box is a node, and its colour shows its status:

| Colour | Status |
|---|---|
| grey | `PENDING`: waiting on its dependencies |
| blue, pulsing | `RUNNING` |
| green | `COMPLETE` |
| red | `FAILED` |
| faded, struck through | `CANCELLED`: invalidated by an upstream failure |

Solid edges are dependencies (`deps`). Dashed edges are membership only (`parent`).
The header shows the latest planner demand (`BOOTSTRAP`, `REPAIR` or `EXPANSION`) and
live counts.

### 1. Execution overlaps planning

The workspace starts empty, so the runtime emits `NEED_PLANNER: BOOTSTRAP`. The planner
streams `ADD_NODE` events one at a time, and each node is dispatched as soon as its
dependencies are met. Both `web_search` nodes are running before the rest of the plan
has finished arriving.

![Planner streaming the graph while the first tools run](docs/images/1-streaming.png)

### 2. A failure cancels only its downstream cone

`fetchB` fails. The runtime cancels exactly the nodes downstream of it (`extractB`,
`synthesis-B`) and emits `NEED_PLANNER: REPAIR`. Line A is independent of the failure,
so it keeps running. In this frame `extractA` is still in flight while the repair
planner is already wiring a recovered branch back onto the surviving `searchB` result.

![Failed node in red, its cone struck through, the recovered branch starting](docs/images/2-repair.png)

### 3. Healed: everything else was reused

The recovered branch completes. Nothing upstream was re-run, and nothing in line A was
touched. Final state: 13 nodes, 10 done, 1 failed, 2 cancelled.

![Final healed graph](docs/images/3-healed.png)

### 4. Inspect any node

Click a node to see its inputs and its output, or its error if it failed.

![Side panel showing the failed node's input and error](docs/images/4-inspect.png)

## How it works

- **One serializer.** A single event loop applies every event in total order, which
  makes the reactive model race-free without locks.
- **Two disjoint vocabularies.** Planners emit *intent*, and only one event type:
  `ADD_NODE`. The runtime emits *facts*: `NODE_COMPLETE`, `NODE_FAILED`,
  `NODE_CANCELLED`, `GRAPH_CREATED`, `GRAPH_COMPLETE` and `NEED_PLANNER`.
- **State is a fold of the log.** Graphs, ownership, reverse dependencies and the
  dashboard view are all pure projections of one append-only event log, so replaying
  the log reproduces state exactly.
- **Node-level repair.** On failure the runtime computes the downstream cone, cancels
  exactly those nodes, and starts one repair planner in a fresh graph. That planner
  reuses surviving results and re-plans only what was invalidated.
- **Nodes are the only primitive.** Planner, Tool, Narrator and ExpansionPoint all
  implement one method: `async forward(ctx)`.

The full design is in [`MVP_SPEC.md`](MVP_SPEC.md).

## Run it

Requires Python ≥ 3.11 and [uv](https://docs.astral.sh/uv/).

```bash
uv sync

# Deterministic self-healing demo (no credentials). This is the run shown above.
uv run python scripts/run_dashboard.py
# → open http://127.0.0.1:8000 within 4 seconds to watch it build live
```

Set `DASH_PORT` to use a different port. The dashboard replays the event log to late
joiners, so opening it after the run still shows the final state.

### Showcase apps (real LLM planner)

These need a `.env` in the repo root with Bedrock credentials (`AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `BEDROCK_MODEL_ID`) and a `SERPER_API_KEY` for
web search.

```bash
# Deep research: type a goal in the dashboard, or pass one on the command line
uv run python scripts/research.py "your question"
uv run python scripts/research.py --inject-failure "your question"   # watch it self-heal

# Survey-paper writer: outline → section drafts → critique → composed paper (MD/HTML/PDF)
uv run python scripts/paper.py "your topic"
```

## Layout

```
workspace_runtime/   the core: events, workspace (log fold), event loop, planner, replay
  dashboard/         Starlette SSE server + a single static index.html
research/            deep-research tool catalog (search, fetch, extract, critique, synthesize)
paper/               survey-paper tool catalog built on the same core
scripts/             entry points: demo dashboard, research, paper
tests/               pytest suite
```

## Tests

```bash
uv run pytest tests/test_repair.py   # or any single file
```
