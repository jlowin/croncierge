"""An interruptible deadline timer, independent of any client connection."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import ParamSpec, TypeVar

from fastmcp import FastMCP

logger = logging.getLogger(__name__)
Tick = Callable[[datetime, datetime], Awaitable[datetime | None]]


_P = ParamSpec("_P")
_T = TypeVar("_T")


async def commit(
    wake: Callable[[], None] | None,
    write: Callable[_P, _T],
    /,
    *args: _P.args,
    **kwargs: _P.kwargs,
) -> _T:
    """A write already running in a thread outlives a cancelled MCP request.

    Schedule the wake from that thread, after commit, so cancellation cannot
    strand a deadline or event. Conditional writes return False on a no-op.
    """
    loop = asyncio.get_running_loop()

    def run() -> _T:
        result = write(*args, **kwargs)
        if wake is not None and result is not False:
            loop.call_soon_threadsafe(wake)
        return result

    return await asyncio.to_thread(run)


class Timer:
    def __init__(self, tick: Tick):
        self.tick = tick
        self.changed = asyncio.Event()

    @asynccontextmanager
    async def lifespan(self, server: FastMCP) -> AsyncGenerator[dict, None]:
        async with asyncio.TaskGroup() as tasks:
            worker = tasks.create_task(self.run(datetime.now(UTC)))
            try:
                yield {}
            finally:
                worker.cancel()

    async def run(self, started_at: datetime) -> None:
        while True:
            # Clear before reading so a concurrent earlier insert can't be lost.
            self.changed.clear()
            try:
                deadline = await self.tick(datetime.now(UTC), started_at)
            except Exception:
                logger.exception("Croncierge timer failed. Retrying in one second.")
                delay = 1.0
            else:
                delay = None
                if deadline is not None:
                    # Recheck the wall clock periodically after suspend or a clock step.
                    delay = min(60.0, (deadline - datetime.now(UTC)).total_seconds())
                    if delay <= 0:
                        await asyncio.sleep(0)
                        continue
            try:
                await asyncio.wait_for(self.changed.wait(), timeout=delay)
            except TimeoutError:
                pass
