"""Dagster code location for the active feed definitions in one Croncierge broker."""

import asyncio
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import dagster as dg

from ._components import FeedComponent, definitions, snapshot
from ._producers import check, worker_store
from ._state import FeedLibrary
from .definitions import FeedType
from .feeds import Feed
from .sqlite import SQLiteStore, SQLStore

__all__ = ["FeedComponent", "FeedLibrary", "defs", "feed_sensor"]


@dg.definitions
def defs() -> dg.Definitions:
    """Load the broker's current job and trigger for each active polling feed."""
    return definitions(snapshot())


def feed_sensor(
    database: str | Path | None = None,
    *,
    feed_types: Sequence[FeedType[Any]] = (),
    feeds: Sequence[Feed] = (),
):
    """Legacy shared sensor for an existing deployment. Use defs for per-feed runs."""
    path = Path(database).expanduser().resolve() if database else None

    async def evaluate(store: SQLStore) -> str:
        due = store.due_polls(time.time(), limit=16)
        results = await asyncio.gather(
            *(check(store, f, c, feed_types=feed_types, feeds=feeds) for f, c in due),
            return_exceptions=True,
        )
        errors = sum(isinstance(result, BaseException) for result in results)
        if errors:
            raise RuntimeError(f"Failed to persist or signal {errors} sensor checks.")
        return f"{len(due)} due, {results.count(True)} successful."

    @dg.sensor(
        minimum_interval_seconds=15, default_status=dg.DefaultSensorStatus.RUNNING
    )
    def croncierge_feeds():
        store = SQLiteStore(path, existing=True) if path else worker_store()
        with store.own_timer(suffix=".poll.lock"):
            return dg.SkipReason(asyncio.run(evaluate(store)))

    return croncierge_feeds
