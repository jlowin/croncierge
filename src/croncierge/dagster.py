"""Optional Dagster code location. Run beside a broker using --scheduler dagster."""

import asyncio
import logging
import os
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx2
from dagster import DefaultSensorStatus, Definitions, SkipReason, sensor  # ty: ignore[import-not-found]

from ._http import _retry_delay
from ._polls import marker
from .definitions import Definition, FeedType
from .events import producer_event
from .feeds import Feed
from .sqlite import SQLiteStore
from .weather import rain

logger = logging.getLogger(__name__)


def feed_sensor(
    database: str | Path | None = None,
    *,
    feed_types: Sequence[FeedType[Any]] = (),
    feeds: Sequence[Feed] = (),
):
    """Pass the same trusted polling factories and Python declarations as the server."""
    path = Path(database).expanduser().resolve() if database else None
    factories = {item.name: item for item in feed_types}
    factories[rain.name] = rain
    installed = {item.name: item for item in feeds}

    def resolve(feed: Definition) -> Feed:
        if public := feed.public_source:
            source, seconds = public
            return source.producer(name=feed.name, seconds=seconds)
        if feed.type == "installed":
            return installed[feed.name]
        factory = factories[feed.type]
        settings = factory.config_model.model_validate(feed.config, extra="forbid")
        producer = factory.build(settings)
        if not isinstance(producer, Feed) or not producer.polling:
            raise ValueError("Expected a polling source.")
        return producer

    async def check(store: SQLiteStore, feed: Definition, cursor: str | None) -> bool:
        items = {}
        position = cursor
        retry_after = 0.0
        try:
            source = resolve(feed)
            # PublicFeed._next_batch retries internally. Only the next sensor
            # evaluation can authorize another read.
            async with asyncio.timeout(40):
                batch = await source.read(cursor)
            if batch is not None:
                items = {
                    key: producer_event(feed, source, data)
                    for key, data in batch.events.items()
                }
                position = batch.cursor
        except Exception as error:  # noqa: BLE001 - isolate operator code
            # Never expose upstream content or credentials in Dagster output.
            logger.warning("Feed %s failed (%s).", feed.name, type(error).__name__)
            delay = (
                _retry_delay(error.response, 0)
                if isinstance(error, httpx2.HTTPStatusError)
                else 0
            )
            retry_after = time.time() + delay
        saved = store.record(
            feed,
            items,
            previous=cursor,
            position=position,
            now=datetime.now(UTC),
            poll_retry_after=retry_after,
        )
        if saved and items:
            marker(store).touch(mode=0o600)
        return saved and not retry_after

    async def evaluate(store: SQLiteStore) -> str:
        due = store.due_polls(time.time(), limit=16)
        results = await asyncio.gather(
            *(check(store, f, c) for f, c in due), return_exceptions=True
        )
        errors = sum(isinstance(result, BaseException) for result in results)
        if errors:
            raise RuntimeError(f"Failed to persist or signal {errors} sensor checks.")
        return f"{len(due)} due, {results.count(True)} successful."

    @sensor(minimum_interval_seconds=15, default_status=DefaultSensorStatus.RUNNING)
    def croncierge_feeds():
        target = path
        if target is None:
            configured = os.getenv("CRONCIERGE_DB")
            if not configured or not Path(configured).expanduser().is_absolute():
                raise ValueError(
                    "Set CRONCIERGE_DB to the absolute broker database path."
                )
            target = Path(configured).expanduser()
        store = SQLiteStore(target, existing=True)
        with store.own_timer(suffix=".poll.lock"):
            return SkipReason(asyncio.run(evaluate(store)))

    return croncierge_feeds


defs = Definitions(sensors=[feed_sensor()])
