"""Wire protocol + ack-gating helpers for the Coffee Shop visualizer."""
from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, asdict, field
from typing import Literal, Optional, Callable, Awaitable

from fastapi import WebSocket

Character = Literal["barista_maker", "barista_cashier", "supplier", "manager", "customer", "system"]
Action = Literal["move", "say", "wait_approval", "done", "spawn", "despawn", "cash", "tool", "inventory", "day", "report"]
Location = Literal["counter", "storage", "office", "pickup", "door", "entry", "register", "external"]


@dataclass
class Event:
    character: Character
    action: Action
    location: Optional[Location] = None
    text: Optional[str] = None
    requires_ack: bool = True
    extra: Optional[dict] = None
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    def to_json(self) -> dict:
        return asdict(self)


class Session:
    """Per-connection state: ack/approval futures + a command queue + a live task."""

    def __init__(self, ws: WebSocket):
        self.ws = ws
        self._pending_acks: dict[str, asyncio.Future] = {}
        self._pending_approvals: dict[str, asyncio.Future] = {}
        self.command_queue: asyncio.Queue = asyncio.Queue()
        self._reader_task: Optional[asyncio.Task] = None
        self._live_task: Optional[asyncio.Task] = None
        self.live_running: bool = False

    async def start(self):
        self._reader_task = asyncio.create_task(self._reader())

    async def stop(self):
        if self._reader_task:
            self._reader_task.cancel()
        self.stop_live()
        for fut in list(self._pending_acks.values()) + list(self._pending_approvals.values()):
            if not fut.done():
                fut.cancel()

    async def _reader(self):
        try:
            while True:
                msg = await self.ws.receive_json()
                mtype = msg.get("type")
                eid = msg.get("event_id")
                if mtype == "ack" and eid in self._pending_acks:
                    fut = self._pending_acks.pop(eid)
                    if not fut.done():
                        fut.set_result(True)
                elif mtype == "approval" and eid in self._pending_approvals:
                    fut = self._pending_approvals.pop(eid)
                    if not fut.done():
                        fut.set_result(bool(msg.get("approved", True)))
                else:
                    # commands (run / start_live / stop_live, etc.)
                    await self.command_queue.put(msg)
        except Exception:
            pass

    async def emit(self, event: Event) -> None:
        await self.ws.send_json(event.to_json())
        if not event.requires_ack:
            return
        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()
        self._pending_acks[event.event_id] = fut
        try:
            await fut
        except asyncio.CancelledError:
            self._pending_acks.pop(event.event_id, None)
            raise

    async def emit_parallel(self, events: list[Event]) -> None:
        await asyncio.gather(*(self.emit(e) for e in events))

    async def await_approval(self, event_id: str, timeout: float = 60.0) -> tuple[bool, bool]:
        """Returns (approved, was_timeout). Timeout = auto-approve."""
        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()
        self._pending_approvals[event_id] = fut
        try:
            return await asyncio.wait_for(fut, timeout=timeout), False
        except asyncio.TimeoutError:
            self._pending_approvals.pop(event_id, None)
            return True, True

    # ---------- live mode ----------
    def start_live(self, coro_factory: Callable[[], Awaitable[None]]) -> None:
        if self._live_task and not self._live_task.done():
            return
        self.live_running = True
        self._live_task = asyncio.create_task(self._live_loop(coro_factory))

    def stop_live(self) -> None:
        self.live_running = False
        if self._live_task and not self._live_task.done():
            self._live_task.cancel()

    async def _live_loop(self, coro_factory: Callable[[], Awaitable[None]]) -> None:
        try:
            while self.live_running:
                await coro_factory()
                await asyncio.sleep(2.0)  # gap between customers
        except asyncio.CancelledError:
            pass
        finally:
            self.live_running = False
