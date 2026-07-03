"""Workspace Runtime -- a generic streaming graph-execution core.

A single serialized event loop authors and runs a dependency graph of work: an LLM
*planner* emits nodes (ADD_NODE only), the runtime dispatches each the instant its deps
complete, and a failure re-plans only its downstream cone while independent results
survive. The framework is domain-agnostic; a developer supplies a tool catalog + a goal.

The developer does exactly these things:
  1. Register the tools     -- register_tool(node_type, impl, description=..., inputs=...)
  2. (optional) Guide the planner -- planning.set_system_prompt("...")   (empty = pure I/O)
  3. Attach the listeners   -- loop.subscribe(fn)   (e.g. a dashboard hub or a logger)
  4. Invoke with the goal   -- loop.goal = "..."; await loop.run_until_idle()

Everything else -- the planner (generic bootstrap/repair/expansion prompts), the event
loop, cone repair, streaming emission -- is the framework's. The developer never writes
a planner or a prompt.

Public API:
  register_tool, NodeContext              -- declare a tool + what its impl receives
  Workspace, EventLoop                    -- the runtime
  workspace_runtime.planning              -- the planner (normally left alone)
  workspace_runtime.dashboard             -- live view (DashboardHub, make_app)
"""
from workspace_runtime.nodes import register_tool, NodeContext
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop

__all__ = ["register_tool", "NodeContext", "Workspace", "EventLoop"]
