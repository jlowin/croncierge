"""Opt in with CRONCIERGE_TEST_POSTGRES pointing at a disposable test database."""

import asyncio
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from importlib import import_module
from uuid import uuid4

import pytest

from croncierge.definitions import Definition
from croncierge.events import FeedEvent
from croncierge.postgres import PostgresStore

NOW = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture
def dsn():
    database = os.getenv("CRONCIERGE_TEST_POSTGRES")
    if not database:
        pytest.skip("Set CRONCIERGE_TEST_POSTGRES for PostgreSQL integration tests.")
    pg = import_module("psycopg")
    sql = import_module("psycopg.sql")
    conninfo = import_module("psycopg.conninfo")
    schema = "croncierge_test_" + uuid4().hex
    with pg.connect(database, autocommit=True) as conn:
        name = sql.Identifier(schema)
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(name))
        try:
            yield conninfo.make_conninfo(database, options=f"-c search_path={schema}")
        finally:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(name))


def test_worker_requires_initialized_schema_and_independent_locks(dsn):
    with pytest.raises(ValueError, match="start the broker"):
        PostgresStore(dsn, existing=True)
    owner = PostgresStore(dsn)
    worker = PostgresStore(dsn, existing=True)
    assert owner.head() == worker.head()
    with owner.own_timer(), worker.own_timer(suffix=".feed.lock"):
        with pytest.raises(RuntimeError), worker.own_timer():
            pytest.fail("Duplicate broker")
        with pytest.raises(RuntimeError), owner.own_timer(suffix=".feed.lock"):
            pytest.fail("Duplicate worker")
        with owner.own_timer(suffix=".another.lock"):
            worker.create(Definition.create("news", now=NOW))
    with worker.own_timer(), owner.own_timer(suffix=".feed.lock"):
        assert owner.get("news") == worker.get("news")


def test_worker_commit_reopen_and_stale_poll(dsn):
    broker = PostgresStore(dsn)
    feed = Definition.create(
        "news", type="catalog", config={"source": "fastmcp"}, now=NOW
    )
    inbox = Definition.create(
        "combined", type="aggregate", config={"sources": ["news"]}, inbox=True, now=NOW
    )
    broker.install([inbox, feed])
    broker.schedule_polls([(feed, 60)])
    worker = PostgresStore(dsn, existing=True)
    assert worker.due_polls(NOW.timestamp(), 1) == [(feed, None)]
    start = broker.head()
    event = FeedEvent(feed="news", type="released", payload={"version": "1"})
    wrong = event.model_copy(update={"feed": "wrong"})
    with pytest.raises(ValueError):
        worker.record(
            feed,
            {"a": event, "b": wrong},
            previous=None,
            position="bad",
            now=NOW,
            poll_retry_after=0,
        )
    assert worker.position(feed) is None
    assert broker.head() == start
    assert worker.poll_status(feed) is None
    assert worker.record(
        feed, {"a": event}, previous=None, position="first", now=NOW, poll_retry_after=0
    )
    reopened = PostgresStore(dsn)
    assert reopened.position(feed) == "first"
    assert reopened.inherited_deadline(feed, 60) == NOW.timestamp() + 60
    assert not reopened.due_polls(NOW.timestamp(), 1)
    page = reopened.read(start, count=10, now=NOW)
    assert not page.truncated
    assert [e.data["feed"] for _, e in page.entries] == ["news", "combined"]
    assert page.cursor == reopened.head()
    broker.replace(feed, feed.update(paused=True, now=NOW))
    assert not worker.record(
        feed,
        {"b": event},
        previous="first",
        position="late",
        now=NOW,
        poll_retry_after=0,
    )
    assert broker.delete(feed.name, expected_id=feed.id)
    [copy] = reopened.history("combined", now=NOW).events
    assert copy.data.source == "news"
    assert reopened.delete_event("combined", copy.event_id)
    assert broker.head() == page.cursor


def test_competing_workers_commit_only_one_batch_per_checkpoint(dsn):
    broker = PostgresStore(dsn)
    feed = broker.create(
        Definition.create("news", type="catalog", config={"source": "fastmcp"}, now=NOW)
    )
    broker.schedule_polls([(feed, 60)])
    cursor = broker.head()

    def commit(key):
        worker = PostgresStore(dsn, existing=True)
        item = FeedEvent(feed="news", type="released", payload={"version": key})
        return worker.record(
            feed, {key: item}, previous=None, position=key, now=NOW, poll_retry_after=0
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(commit, ["A", "B"]))
    assert sum(outcomes) == 1
    [(end, event)] = broker.read(cursor, count=10, now=NOW).entries
    assert end == broker.head()
    assert event.data["payload"]["version"] == broker.position(feed)


def test_concurrent_clock_ticks_and_ordered_publications(dsn):
    first = PostgresStore(dsn)
    second = PostgresStore(dsn, existing=True)
    alarm = Definition.create("wake", type="clock", config={"when": "in 1m"}, now=NOW)
    first.create(alarm, preview=True)
    assert not second.list_feeds()
    first.create(alarm)
    first.create(Definition.create("updates", now=NOW))
    start = second.head()
    due = NOW + timedelta(minutes=1)
    with ThreadPoolExecutor(max_workers=4) as pool:
        ticks = list(pool.map(lambda db: db.tick(due), [first, second]))
        assert sorted(n for n, _ in ticks) == [0, 1]
        published = list(
            pool.map(lambda n: second.publish("updates", str(n), now=due), range(12))
        )
    page = first.read(start, count=20, now=due)
    assert not page.truncated
    assert len(page.entries) == 13
    assert {e.event_id for _, e in page.entries[1:]} == {e.event_id for e in published}
    assert page.cursor == second.head()


async def test_worker_wakes_listener_and_listener_reconciles_at_startup(dsn):
    broker = PostgresStore(dsn)
    worker = PostgresStore(dsn, existing=True)
    worker.create(Definition.create("news", now=NOW))
    worker.publish("news", "before LISTEN", now=NOW)
    wake = asyncio.Event()
    task = asyncio.create_task(broker.watch_polls(wake.set))
    try:
        await asyncio.wait_for(wake.wait(), timeout=5)
        wake.clear()
        await asyncio.to_thread(worker.publish, "news", "after LISTEN", now=NOW)
        await asyncio.wait_for(wake.wait(), timeout=5)
        assert len(broker.history("news", now=NOW).events) == 2
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


def test_invalid_dsn_is_not_disclosed():
    pytest.importorskip("psycopg")
    with pytest.raises(RuntimeError) as caught:
        PostgresStore("secret-that-should-not-appear")
    assert "secret" not in str(caught.value)


async def test_detached_job_delivers_to_an_mcp_subscriber_and_saves_for_replay(
    dsn, tmp_path, monkeypatch
):
    from contextlib import aclosing

    from fastmcp import Client
    from fastmcp_events import (
        EventsClientExtension,
        poll_events_mcp,
        subscribe_events,
    )

    from croncierge import FEED_EVENT, Croncierge
    from croncierge._components import definitions, snapshot
    from croncierge._registrations import Registration

    monkeypatch.delenv("CRONCIERGE_DB", raising=False)
    monkeypatch.setenv("CRONCIERGE_POSTGRES_DSN", dsn)
    broker = PostgresStore(dsn)
    worker = PostgresStore(dsn, existing=True)
    script = """
from croncierge import Batch, Feed, FeedType, Message
from pydantic import BaseModel

class Options(BaseModel):
    station: str

class Observation(Feed):
    async def poll(self, cursor):
        current = str(int(cursor or "0") + 1)
        return Batch(current, {current: Message(topic=self.name, message=current)})

feed_types = [FeedType("observation", Options, lambda config: Observation(config.station, every=15))]
"""
    module = tmp_path / "station.py"
    module.write_text(script)
    monkeypatch.setenv("CRONCIERGE_FEEDS_MODULE", str(module))
    server = Croncierge(store=broker, scheduler="dagster", feed_module=module)
    filters = {"feeds": ["readings"]}
    async with Client(server, extensions=[EventsClientExtension()]) as subscriber:
        subscription = subscribe_events(
            subscriber, FEED_EVENT, filters, delivery="push"
        )
        async with aclosing(aiter(subscription)) as stream, asyncio.timeout(15):
            pending = asyncio.create_task(anext(stream))
            while subscription.cursor is None:
                await asyncio.sleep(0.01)
            async with Client(server) as creator:
                await creator.call_tool(
                    "create_observation_feed",
                    {"name": "readings", "station": "test", "inbox": True},
                )
            while not worker.registered_polls():
                await asyncio.sleep(0.01)
            [reg] = [Registration.of(*row) for row in worker.registered_polls()]
            run = definitions(snapshot()).resolve_job_def(reg.job)
            assert (await asyncio.to_thread(run.execute_in_process)).success
            event = await pending
            assert event.data["payload"]["message"] == "1"
            cursor = (await poll_events_mcp(subscriber, FEED_EVENT, filters)).cursor

    with worker._transaction(write=True) as db:
        db.execute("UPDATE feed_polls SET checked=checked-16")
    assert (await asyncio.to_thread(run.execute_in_process)).success
    restarted = Croncierge(
        store=PostgresStore(dsn), scheduler="dagster", feed_module=module
    )
    async with Client(restarted, extensions=[EventsClientExtension()]) as subscriber:
        result = await poll_events_mcp(subscriber, FEED_EVENT, filters, cursor=cursor)
        [new] = result.events
        assert new.data["payload"]["message"] == "2"
        history = await restarted.list_events("readings")
        assert [e.event_id for e in history.events] == [event.event_id, new.event_id]
        assert worker.position(worker.get("readings")) == "2"
