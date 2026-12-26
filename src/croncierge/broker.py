"""Run configured producers independently of connected MCP clients."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncGenerator, Sequence
from contextlib import aclosing, asynccontextmanager, nullcontext
from copy import copy
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from fastmcp import FastMCP
from fastmcp_events import subscribe_events

from ._deployment import DeploymentSync
from ._embedded import EmbeddedDagster
from ._location import DagsterDeployment
from ._polls import watch_polls
from ._producers import WORKER_REQUIRED
from ._registrations import Registration
from .definitions import BUILTINS, PUBLIC_TYPES, Definition, FeedType, Producer
from .events import FeedEvent, FeedEvents, event_schema, producer_event
from .feeds import Feed, FeedCheck, MCPFeed, ProjectionError
from .log import BrokerLog
from .postgres import PostgresStore
from .runtime import Timer, commit
from .sqlite import SQLiteStore, SQLStore
from .storage import Store
from .weather import rain
from .webhooks import AllowedWebhooks

if TYPE_CHECKING:
    from .server import Croncierge

logger = logging.getLogger(__name__)


class Broker:
    def __init__(
        self,
        server: Croncierge,
        store: Store,
        webhooks: AllowedWebhooks | None,
        *,
        feed_types: Sequence[FeedType[Any]],
        catalog: bool,
        scheduler: str | DagsterDeployment,
        dagster_env: dict[str, str] | None,
        inline_types: set[str],
    ):
        self.inline_types = inline_types
        self.embedded = None
        self.deployment: DeploymentSync | None = None
        self._destination = None
        self.polls = None
        self.registrations: dict[str, Registration] = {}
        if scheduler not in ("local", "embedded", "dagster") and not isinstance(
            scheduler, DagsterDeployment
        ):
            raise ValueError("Choose embedded, dagster or local scheduling.")
        if scheduler != "local":
            if not isinstance(store, SQLStore):
                raise ValueError(
                    "Dagster scheduling requires SQLiteStore or PostgresStore."
                )
            self.polls = store
        if scheduler == "embedded":
            if not isinstance(store, SQLiteStore):
                raise ValueError("Embedded Dagster requires SQLiteStore.")
            self.embedded = EmbeddedDagster(store.path, env=dagster_env)
        elif isinstance(scheduler, DagsterDeployment):
            if scheduler.plus and not isinstance(store, PostgresStore):
                raise ValueError("Dagster+ requires shared PostgreSQL storage.")
            self._destination = scheduler
        self.server = server
        self.store = store
        self.running = False
        self.stopped = False
        self.models = dict(BUILTINS)
        if not catalog:
            for kind in PUBLIC_TYPES:
                del self.models[kind]
        self.custom: dict[str, FeedType[Any]] = {}
        if catalog:
            self.models[rain.name] = rain.config_model
            self.custom[rain.name] = rain
        for item in feed_types:
            if (
                item.name in self.models
                or item.name in PUBLIC_TYPES
                or item.name in {"installed", rain.name}
            ):
                raise ValueError(f"Duplicate or reserved feed type: {item.name}")
            self.models[item.name] = item.config_model
            self.custom[item.name] = item
        self.installed: dict[str, Producer] = {}
        self.log = BrokerLog(
            store, can_publish=self.can_publish, on_append=self.published
        )
        self.webhooks = webhooks
        self.events = FeedEvents(log=self.log, webhooks=webhooks)
        self.timer = Timer(self._tick)
        self.sources_changed = asyncio.Event()
        self.checks: dict[tuple[str, int], FeedCheck] = {}
        # A replacement factory can reject saved settings even if its Pydantic
        # model hasn't changed. Check before serving tools, outside write locks.
        self._unavailable: dict[str, dict[str, Any]] = {}
        if self.custom:
            for saved in store.list_feeds():
                if saved.type in self.custom:
                    try:
                        event_schema(
                            saved,
                            self.producer(saved),
                            publishable=self.accepts_messages(saved.type),
                        )
                    except Exception as error:  # noqa: BLE001 - isolate operator code
                        self._unavailable_source(saved, error)

    def _unavailable_source(self, feed: Definition, error: Exception) -> None:
        self._unavailable[feed.id] = feed.config
        logger.error("Cannot load feed %s (%s)", feed.name, type(error).__name__)

    def producer(self, definition: Definition) -> Producer | None:
        """Resolve only trusted sources configured on this server."""
        if definition.type == "installed":
            return self.installed.get(definition.name)
        if definition.type in PUBLIC_TYPES:
            if "catalog" not in self.models:
                raise ValueError("The server operator has disabled catalog feeds.")
            public = definition.public_source
            assert public is not None
            source, seconds = public
            return source.producer(name=definition.name, seconds=seconds)
        if definition.type in ("topic", "clock", "aggregate"):
            return None
        factory = self.custom.get(definition.type)
        if factory is None:
            raise ValueError(f"Unknown feed type {definition.type!r}.")
        settings = factory.config_model.model_validate(
            definition.config, extra="forbid"
        )
        source = factory.build(settings)
        if (
            self.embedded
            and definition.type in self.inline_types
            and isinstance(source, Feed)
        ):
            raise ValueError(WORKER_REQUIRED)
        if not (
            isinstance(source, MCPFeed) or isinstance(source, Feed) and source.polling
        ):
            raise TypeError("A feed type must build a polling Feed or an MCPFeed.")
        return source

    def accepts_messages(self, kind: str) -> bool:
        return kind == "topic" or kind in self.custom and self.custom[kind].publishable

    def available(self, feed: Definition) -> bool:
        if feed.type == "installed":
            return feed.name in self.installed
        return (
            feed.type in self.models and self._unavailable.get(feed.id) != feed.config
        )

    def can_publish(self, feed: Definition) -> bool:
        """The current server determines capabilities, including after a restart."""
        if feed.type == "installed":
            source = self.installed.get(feed.name)
            return bool(source and source.publishable)
        if feed.type in BUILTINS:
            return feed.publishable
        return self.accepts_messages(feed.type) and self.available(feed)

    def notify(self) -> None:
        """Wake each delivery mechanism only after events are committed."""
        self.log.notify()
        if self.webhooks:
            self.webhooks.wake()

    def published(self) -> None:
        """A new arrival can also introduce the earliest expiry deadline."""
        self.notify()
        self.timer.changed.set()

    async def _tick(self, now: datetime, started_at: datetime) -> datetime | None:
        count, deadline = await asyncio.to_thread(self.store.tick, now)
        if count:
            self.notify()
        return deadline

    @asynccontextmanager
    async def lifespan(self, server: FastMCP) -> AsyncGenerator[dict, None]:
        with self.store.own_timer():
            if self._destination:
                self.deployment = DeploymentSync(self._destination)
            if isinstance(self.store, SQLStore):
                # Revoke previous registrations before serving, even when restarting
                # in Dagster mode with fewer trusted declarations or --no-catalog.
                with self.store.own_timer(suffix=".poll.lock"):
                    self.store.schedule_polls([])
            await asyncio.to_thread(self.store.install, [])
            self.sources_changed.set()
            self.running, self.stopped = True, False
            try:
                async with (
                    self.timer.lifespan(server),
                    self.embedded or nullcontext(),
                    asyncio.TaskGroup() as tasks,
                ):
                    supervisor = tasks.create_task(self._supervise())
                    watcher = None
                    if isinstance(self.polls, SQLiteStore):
                        watcher = tasks.create_task(
                            watch_polls(self.polls, self.published)
                        )
                    elif isinstance(self.polls, PostgresStore):
                        watcher = tasks.create_task(
                            self.polls.watch_polls(self.published)
                        )
                    sync = (
                        tasks.create_task(self.deployment.run())
                        if self.deployment
                        else None
                    )
                    try:
                        yield {}
                    finally:
                        supervisor.cancel()
                        if watcher:
                            watcher.cancel()
                        if sync:
                            sync.cancel()
            finally:
                self.running, self.stopped = False, True
                self.checks.clear()
                self.registrations.clear()

    async def _supervise(self) -> None:
        """Reconcile on configuration changes, outside any caller's auth context."""
        running: dict[str, tuple[Definition, asyncio.Task[None] | Feed]] = {}
        async with asyncio.TaskGroup() as tasks:
            while True:
                await self.sources_changed.wait()
                self.sources_changed.clear()
                try:
                    feeds = await asyncio.to_thread(self.store.list_feeds)
                except Exception:
                    logger.exception("Cannot read producer configuration. Retrying.")
                    await asyncio.sleep(1)
                    self.sources_changed.set()
                    continue
                desired = {
                    f.name: f
                    for f in feeds
                    if not f.paused
                    and f.type not in {"clock", "topic", "aggregate"}
                    and self.available(f)
                }
                for name, (old, task) in list(running.items()):
                    if old != desired.get(name) or (
                        isinstance(task, asyncio.Task) and task.done()
                    ):
                        if isinstance(task, asyncio.Task):
                            task.cancel()
                        self.checks.pop((old.id, old.revision), None)
                        del running[name]
                for name, definition in desired.items():
                    if name in running:
                        continue
                    try:
                        source = self.producer(definition)
                        if source is None:
                            continue
                        if definition.type != "installed":
                            # A factory can reuse a template. Each running instance
                            # must act on its own saved feed, including inside poll().
                            if getattr(source, "_owner", None) is not None:
                                source = copy(source)
                            source._bind(self.server, name, definition.id)
                    except Exception as error:  # noqa: BLE001 - isolate operator code
                        self._unavailable_source(definition, error)
                        continue
                    if self.polls and isinstance(source, Feed):
                        self.checks[definition.id, definition.revision] = FeedCheck()
                        running[name] = (definition, source)
                    else:
                        running[name] = (
                            definition,
                            tasks.create_task(self._run(definition, source)),
                        )
                if self.polls:
                    try:
                        active = [
                            (f, s.every)
                            for f, s in running.values()
                            if isinstance(s, Feed)
                        ]
                        desired_polls = {
                            f.id: Registration.of(f, every) for f, every in active
                        }
                        # A cancelled thread can otherwise commit stale permissions
                        # after a replacement broker has taken the process lock.
                        registration = asyncio.create_task(
                            asyncio.to_thread(self.polls.schedule_polls, active)
                        )
                        try:
                            await asyncio.shield(registration)
                        except asyncio.CancelledError:
                            await registration
                            raise
                        if self.embedded and desired_polls != self.registrations:
                            self.embedded.changed(bool(active))
                        if self.deployment:
                            self.deployment.changed(frozenset(desired_polls.values()))
                        self.registrations = desired_polls
                    except Exception:
                        logger.exception("Cannot register periodic feeds. Retrying.")
                        await asyncio.sleep(1)
                        self.sources_changed.set()

    async def _run(self, feed: Definition, source: Producer) -> None:
        check = FeedCheck()
        if isinstance(source, Feed):
            self.checks[feed.id, feed.revision] = check
        delay = 1
        while True:
            try:
                if isinstance(source, Feed) and isinstance(self.store, SQLStore):
                    deadline = await asyncio.to_thread(
                        self.store.inherited_deadline, feed, source.every
                    )
                    if deadline > time.time():
                        saved = await asyncio.to_thread(self.store.poll_status, feed)
                        if saved:
                            check.status = saved.status
                            check.last_success_at = saved.last_success_at
                        await asyncio.sleep(deadline - time.time())
                cursor = await asyncio.to_thread(self.store.position, feed)
                if isinstance(source, MCPFeed):
                    await self._relay(feed, source, cursor)
                    return
                while True:
                    batch = await source._next_batch(cursor, check=check)
                    if batch is not None:
                        items = {
                            key: producer_event(feed, source, data)
                            for key, data in batch.events.items()
                        }
                        if not await self._save(feed, items, cursor, batch.cursor):
                            return
                        cursor = batch.cursor
                    check.last_success_at = datetime.now(UTC)
                    check.status = "ok"
                    delay = 1
                    await asyncio.sleep(source.every)
            except Exception as error:  # noqa: BLE001 - retry independent sources
                check.status = "retrying"
                # Producer failures can include private upstream content.
                reason = (
                    str(error)
                    if isinstance(error, ProjectionError)
                    else type(error).__name__
                )
                logger.warning(
                    "Feed %s failed (%s). Retrying in %ds.", feed.name, reason, delay
                )
                await asyncio.sleep(delay)
                delay = min(60, delay * 2)

    async def _relay(
        self, feed: Definition, source: MCPFeed, cursor: str | None
    ) -> None:
        async with source.client() as upstream:
            subscription = subscribe_events(
                upstream,
                source.event,
                source.arguments,
                delivery="push",
                cursor=cursor,
            )
            async with aclosing(aiter(subscription)) as stream:
                async for event in stream:
                    item = source.project(event)
                    items = (
                        {event.event_id: FeedEvent.wrap(feed.name, item)}
                        if item
                        else {}
                    )
                    # The SDK advances the cursor on the last event of a batch.
                    # Save even an ignored event's confirmed progress.
                    if (
                        items or cursor != subscription.cursor
                    ) and not await self._save(
                        feed, items, cursor, subscription.cursor, forwarded=True
                    ):
                        return
                    cursor = subscription.cursor

    async def _save(
        self,
        feed: Definition,
        items: dict[str, FeedEvent],
        previous: str | None,
        position: str | None,
        *,
        forwarded: bool = False,
    ) -> bool:
        return await commit(
            self.published if items else None,
            self.store.record,
            feed,
            items,
            previous=previous,
            position=position,
            forwarded=forwarded,
            now=datetime.now(UTC),
        )
