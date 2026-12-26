"""Trusted producer declarations shared by a broker and its Dagster workers."""

import asyncio
import logging
import os
import runpy
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import Any

import httpx2

from ._http import _retry_delay
from ._polls import marker
from .definitions import Definition, FeedType
from .events import producer_event
from .feeds import Feed
from .postgres import PostgresStore
from .sqlite import SQLiteStore, SQLStore
from .weather import rain

WORKER_REQUIRED = (
    "Load custom polling feeds with feed_module so Dagster workers can import them. "
    "Use scheduler='local' for an in-process test."
)

logger = logging.getLogger(__name__)


def worker_store() -> SQLStore:
    """Workers must never initialize an empty database on a misconfigured host."""
    dsn = os.getenv("CRONCIERGE_POSTGRES_DSN")
    path = os.getenv("CRONCIERGE_DB")
    if dsn and path:
        raise ValueError("Choose one Croncierge database.")
    if dsn:
        return PostgresStore(dsn, existing=True)
    if not path or not Path(path).expanduser().is_absolute():
        raise ValueError("Set CRONCIERGE_DB to the absolute broker database path.")
    return SQLiteStore(Path(path).expanduser(), existing=True)


def declarations(
    module: str | None,
) -> tuple[tuple[FeedType[Any], ...], tuple[Feed, ...]]:
    """Only the operator may select a module. Feed settings never supply imports."""
    if not module:
        return (), ()
    try:
        if module.endswith(".py"):
            path = Path(module)
            if not path.is_file():
                raise FileNotFoundError
            # Run just this operator-selected file. Do not add its directory to
            # the import path of the broker or any of the other checks.
            exports = runpy.run_path(str(path), run_name="croncierge_feeds")
        else:
            exports = vars(import_module(module))
        types = tuple(exports.get("feed_types", ()))
        feeds = tuple(exports.get("feeds", ()))
    except Exception as error:  # noqa: BLE001 - never include configuration secrets
        raise ValueError(
            f"Cannot load the operator's feed module ({type(error).__name__}). "
            "Check the module, its dependencies and its environment."
        ) from None
    if not (types or feeds) or not (
        all(isinstance(item, FeedType) for item in types)
        and all(isinstance(item, Feed) and item.polling for item in feeds)
    ):
        raise ValueError("A feed module must export feed_types or polling feeds.")
    return types, feeds


def resolve(
    feed: Definition,
    feed_types: Sequence[FeedType[Any]],
    feeds: Sequence[Feed],
) -> Feed:
    if public := feed.public_source:
        source, seconds = public
        return source.producer(name=feed.name, seconds=seconds)
    if feed.type == "installed":
        return {item.name: item for item in feeds}[feed.name]
    factory = {item.name: item for item in (*feed_types, rain)}[feed.type]
    settings = factory.config_model.model_validate(feed.config, extra="forbid")
    producer = factory.build(settings)
    if not isinstance(producer, Feed) or not producer.polling:
        raise ValueError("Expected a polling source.")
    return producer


async def check(
    store: SQLStore,
    feed: Definition,
    cursor: str | None,
    *,
    feed_types: Sequence[FeedType[Any]] = (),
    feeds: Sequence[Feed] = (),
    environment: bool = False,
) -> bool:
    """One read. Commit the events, checkpoint and backoff in one transaction."""
    items = {}
    position = cursor
    retry_after = 0.0
    try:
        if environment and not feed.public_source and feed.type != rain.name:
            feed_types, feeds = declarations(os.getenv("CRONCIERGE_FEEDS_MODULE"))
            if origins := os.getenv("CRONCIERGE_FEED_ORIGINS"):
                from .web_feeds import web_feed_types

                feed_types = (*feed_types, *web_feed_types(origins=origins.split(",")))
        source = resolve(feed, feed_types, feeds)
        async with asyncio.timeout(40):
            batch = await source.read(cursor)
        if batch is not None:
            items = {
                key: producer_event(feed, source, data)
                for key, data in batch.events.items()
            }
            position = batch.cursor
    except Exception as error:  # noqa: BLE001 - upstream diagnostics can contain secrets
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
    if saved and items and isinstance(store, SQLiteStore):
        marker(store).touch(mode=0o600)
    return saved and not retry_after
