"""Server-owned producers for periodic checks and upstream MCP push streams."""

from __future__ import annotations

import asyncio
import inspect
import math
from abc import ABC, abstractmethod
from collections.abc import Callable, Coroutine, Mapping
from contextlib import aclosing
from dataclasses import dataclass, field
from hashlib import sha256
from typing import Any

from fastmcp import Client
from fastmcp_events import EventFeed, EventOccurrence, EventsExtension, subscribe_events
from fastmcp_events.log import InMemoryEventLog
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, TypeAdapter

from .messages import MESSAGE_EVENT, Message
from .models import Context, Topic
from .store import SQLiteBook

FEED_EVENT = "feed.updated"


class FeedUpdate(BaseModel):
    """A change observed by a server feed. Treat upstream text as untrusted data."""

    model_config = ConfigDict(extra="forbid")

    feed: Topic
    kind: Topic
    title: str = Field(min_length=1, max_length=1024)
    url: str = Field(pattern=r"^https://", max_length=2048)
    occurred_at: AwareDatetime
    details: Context = Field(default_factory=dict)

    def for_subscription(
        self, feed: Topic, kind: Topic | None = None
    ) -> FeedUpdate | None:
        """Select one exact feed from list_feeds and optionally one kind of update."""
        if self.feed == feed and (kind is None or self.kind == kind):
            return self
        return None


@dataclass(frozen=True)
class Batch:
    """One successful poll. Keys are stable identifiers in the upstream source."""

    cursor: str
    events: Mapping[str, BaseModel] = field(default_factory=dict)


Poll = Callable[[str | None], Coroutine[Any, Any, Batch | None]]


@dataclass(frozen=True)
class _Source(ABC):
    """FastMCP owns the lifetime of a single producer for this name."""

    name: str

    def __post_init__(self) -> None:
        TypeAdapter(Topic).validate_python(self.name)
        if self.name in (MESSAGE_EVENT, "schedule.fired", FEED_EVENT):
            raise ValueError(f"Reserved feed name: {self.name}")


@dataclass(frozen=True)
class Feed(_Source):
    """Implement poll(cursor) to check a source every few seconds or minutes."""

    every: float
    model: type[BaseModel] = Message

    def __post_init__(self) -> None:
        super().__post_init__()
        if (
            isinstance(self.every, bool)
            or not math.isfinite(self.every)
            or self.every <= 0
        ):
            raise ValueError("Feed interval must be positive and finite.")
        if not inspect.iscoroutinefunction(self.poll):
            raise TypeError("A feed needs an async poll function.")

    @abstractmethod
    async def poll(self, cursor: str | None) -> Batch | None:
        """Return new items with the next cursor, or None when unchanged."""

    def install(
        self, events: EventsExtension, *, update_type: type[FeedUpdate] = FeedUpdate
    ) -> None:
        if self.model not in (Message, FeedUpdate):
            events.event(self.name)(self.model)

        async def run(source: EventFeed) -> None:
            while True:
                batch = await self._next_batch(source.position)
                if batch is not None:
                    for key, data in batch.events.items():
                        if isinstance(data, FeedUpdate):
                            data = update_type.model_validate(data.model_dump())
                        await events.emit(data, event_id=f"{self.name}:{key}")
                    await source.save_position(batch.cursor)
                await asyncio.sleep(self.every)

        # FastMCP keys a source's checkpoint and supervisor by function name.
        run.__name__ = self.name
        events.source(run)

    async def _next_batch(self, cursor: str | None) -> Batch | None:
        return await self.read(cursor)

    async def read(self, cursor: str | None) -> Batch | None:
        """Read one validated batch for the server or an external runner."""
        batch = await self.poll(cursor)
        if batch is None or batch.cursor == cursor:
            return None
        if not isinstance(batch.cursor, str) or not batch.cursor:
            raise ValueError("Provide a nonempty string cursor for a new batch.")
        # Validate the whole batch before emitting even the first item. A feed
        # can only publish its declared type, never another source's events.
        for key, data in batch.events.items():
            if not isinstance(key, str) or not key or type(data) is not self.model:
                raise ValueError(f"Invalid event in feed {self.name}.")
            if isinstance(data, FeedUpdate) and data.feed != self.name:
                raise ValueError(f"Invalid source for feed {self.name}.")
        return batch


@dataclass(frozen=True)
class _FunctionFeed(Feed):
    function: Poll = field(kw_only=True)

    async def poll(self, cursor: str | None) -> Batch | None:
        return await self.function(cursor)


def feed(
    name: str, *, every: float, model: type[BaseModel] = Message
) -> Callable[[Poll], Feed]:
    """Check an upstream source every N seconds. Return None if unchanged."""

    def register(poll: Poll) -> Feed:
        if not inspect.iscoroutinefunction(poll):
            raise TypeError("A feed needs an async poll function.")
        return _FunctionFeed(name=name, every=every, function=poll, model=model)

    return register


_FORWARDED = "io.croncierge/forwarded"


@dataclass(frozen=True)
class MCPFeed(_Source):
    """Project one upstream MCP push subscription onto local message topics."""

    client: Callable[[], Client] = field(repr=False)
    event: str
    arguments: dict[str, Any] | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        super().__post_init__()
        if not self.event.strip():
            raise ValueError("An MCP feed needs an upstream event name.")
        if inspect.iscoroutinefunction(self.transform) or inspect.isasyncgenfunction(
            self.transform
        ):
            raise TypeError("MCPFeed.transform must be synchronous.")

    @abstractmethod
    def transform(self, event: EventOccurrence) -> Message | None:
        """Select fields safe for this server. Return None to skip an event."""

    def install(self, events: EventsExtension) -> None:
        async def run(source: EventFeed) -> None:
            await self._run(events, source)

        run.__name__ = self.name
        events.source(run)

    async def _forward(self, events: EventsExtension, event: EventOccurrence) -> None:
        # Keep a pair of Croncierge relays from echoing each other.
        if event.name != self.event or (event.meta or {}).get(_FORWARDED):
            return
        try:
            message = self.transform(event)
        except Exception as error:  # noqa: BLE001 - sanitize any operator transform
            # FastMCP logs source exceptions. Validation errors can include the
            # private input that the transformation was supposed to remove.
            raise ValueError(
                f"Feed {self.name} transform failed ({type(error).__name__})."
            ) from None
        if message is None:
            return
        if type(message) is not Message:
            raise TypeError("An MCP feed can only forward a Message.")
        # Upstream IDs can contain private resource names.
        key = sha256(event.event_id.encode()).hexdigest()
        await events.emit(
            message, event_id=f"{self.name}:{key}", meta={_FORWARDED: True}
        )

    async def _run(self, events: EventsExtension, source: EventFeed) -> None:
        async with self.client() as upstream:
            subscription = subscribe_events(
                upstream,
                self.event,
                self.arguments,
                delivery="push",
                cursor=source.position,
            )
            async with aclosing(aiter(subscription)) as stream:
                async for event in stream:
                    await self._forward(events, event)
                    # Several events in one upstream batch can share a cursor.
                    # Forward each one, then save only confirmed progress.
                    if (
                        subscription.cursor is not None
                        and subscription.cursor != source.position
                    ):
                        await source.save_position(subscription.cursor)


class FeedLog(InMemoryEventLog):
    """Keep the source cursor on disk. Subscriber replay stays in memory.

    SQLiteBook.own_timer already excludes a second server for this agenda,
    so the native in-process FastMCP source lease is sufficient.
    """

    def __init__(self, store: SQLiteBook):
        super().__init__()
        self.store = store

    async def source_position(self, source: str) -> str | None:
        return await asyncio.to_thread(self.store.feed_position, source)

    async def save_source_position(self, source: str, position: str) -> None:
        await asyncio.to_thread(self.store.save_feed_position, source, position)
