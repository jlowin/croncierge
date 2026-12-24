"""The broker's storage contract. Each method owns its whole transaction."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from datetime import datetime
from typing import Protocol

from fastmcp_events.log import LogRead
from pydantic import AwareDatetime, BaseModel

from .definitions import Definition
from .events import FeedEvent
from .models import Context


class StoredEvent(BaseModel):
    event_id: str
    timestamp: AwareDatetime
    data: FeedEvent


class History(BaseModel):
    events: list[StoredEvent]
    next_cursor: str | None


class Store(Protocol):
    """Synchronous operations run in worker threads. Support concurrent callers."""

    def own_timer(self) -> AbstractContextManager[None]: ...
    def install(
        self,
        definitions: list[Definition],
        *,
        expected_sources: set[tuple[str, str]] | None = None,
    ) -> list[Definition]:
        """Check bound source identities and attach all declarations atomically.

        Completed declared clocks must outlive their event retention window.
        Return the saved instances in declaration order.
        """
        ...

    def create(
        self, definition: Definition, *, preview: bool = False
    ) -> Definition: ...
    def replace(self, previous: Definition, updated: Definition) -> Definition: ...
    def get(self, name: str, *, expected_id: str | None = None) -> Definition: ...
    def list_feeds(self) -> list[Definition]: ...
    def delete(self, name: str, *, expected_id: str | None = None) -> bool: ...
    def tick(self, now: datetime) -> tuple[int, datetime | None]: ...
    def publish(
        self,
        name: str,
        message: str,
        *,
        context: Context | None = None,
        now: datetime,
        event_id: str | None = None,
        expected_id: str | None = None,
        can_publish: Callable[[Definition], bool] | None = None,
    ) -> StoredEvent: ...
    def history(
        self,
        name: str,
        *,
        now: datetime,
        limit: int = 50,
        after: str | None = None,
        expected_id: str | None = None,
    ) -> History: ...
    def delete_event(
        self, name: str, event_id: str, *, expected_id: str | None = None
    ) -> bool: ...
    def position(self, definition: Definition) -> str | None: ...
    def record(
        self,
        definition: Definition,
        items: Mapping[str, FeedEvent],
        *,
        previous: str | None,
        position: str | None,
        now: datetime,
        forwarded: bool = False,
    ) -> bool:
        """Append a batch and advance its upstream checkpoint together. False if stale."""
        ...

    def head(self) -> str: ...
    def read(self, cursor: str, *, count: int, now: datetime) -> LogRead: ...
