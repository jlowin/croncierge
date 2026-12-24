"""Bridge FastMCP's event log API to the transactions that commit broker events."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime

from fastmcp_events.extension import Event
from fastmcp_events.log import EventLog, LogRead

from .definitions import Definition
from .events import FeedEvent, Published
from .messages import MESSAGE_EVENT
from .runtime import commit
from .storage import Store


class BrokerLog(EventLog):
    """One shared feed.event log. A write wakes all connected streams."""

    def __init__(
        self,
        store: Store,
        *,
        can_publish: Callable[[Definition], bool] | None = None,
        on_append: Callable[[], None] | None = None,
    ):
        self.store = store
        self.can_publish = can_publish
        self.on_append = on_append or self.notify
        self._changed = asyncio.Event()

    def notify(self) -> None:
        """Call on the server event loop after a successful write transaction."""
        changed, self._changed = self._changed, asyncio.Event()
        changed.set()

    async def head(self, name: str) -> str:
        return await asyncio.to_thread(self.store.head)

    async def read(self, name: str, cursor: str, *, count: int) -> LogRead:
        return await asyncio.to_thread(
            self.store.read, cursor, count=count, now=datetime.now(UTC)
        )

    async def wait(self, name: str, cursor: str | None, timeout: float) -> bool:
        # Snapshot before reading the head. A commit between the SELECT and
        # wait() sets this same event, even if nobody was waiting at the time.
        changed = self._changed
        if cursor is not None and cursor != await self.head(name):
            return True
        try:
            async with asyncio.timeout(timeout):
                await changed.wait()
        except TimeoutError:
            return changed.is_set()
        return True

    async def append(self, name: str, event: Event) -> None:
        # A programmatic EventsExtension.emit() has the same permissions as an
        # MCP publisher. Clocks and producers commit with their state in Store.
        data = FeedEvent.model_validate(event.data)
        if data.type != MESSAGE_EVENT or data.source is not None:
            raise ValueError("Only direct topic messages can be published.")
        message = Published.model_validate(data.payload)
        await commit(
            self.on_append,
            self.store.publish,
            data.feed,
            message.message,
            context=message.context,
            now=event.timestamp or datetime.now(UTC),
            event_id=event.event_id,
            can_publish=self.can_publish,
        )
