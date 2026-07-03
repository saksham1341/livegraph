from __future__ import annotations
import asyncio
from workspace_runtime.workspace import Workspace

class EventLoop:
    def __init__(self, workspace: Workspace):
        self.ws = workspace
        self.inbox: asyncio.Queue = asyncio.Queue()
        self.subscribers: list = []
        self.running: set[str] = set()      # node_ids dispatched, not yet terminal
        self._gid = 0
        self._nid = 0

    def subscribe(self, fn) -> None:
        self.subscribers.append(fn)

    def submit(self, event) -> None:
        self.inbox.put_nowait(event)

    def alloc_graph(self) -> str:
        self._gid += 1
        return f"g{self._gid}"

    def alloc_node(self) -> str:
        self._nid += 1
        return f"n{self._nid}"

    def react(self, event) -> None:
        """Effectful scheduling hook. No-op here; filled by later tasks."""

    async def run_until_idle(self) -> None:
        while True:
            if self.inbox.empty() and not self.running:
                return
            event = await self.inbox.get()
            self.ws.apply(event)
            for fn in self.subscribers:
                fn(event)
            self.react(event)
