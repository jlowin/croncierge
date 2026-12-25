"""uv run --locked --with dagster==1.13.35 pytest -q tests/test_dagster.py"""

import asyncio
import time
from contextlib import aclosing
from threading import Event

import httpx2
import pytest
from fastmcp import Client
from fastmcp_events import EventsClientExtension, subscribe_events
from pydantic import BaseModel

from croncierge import (
    FEED_EVENT,
    Batch,
    Croncierge,
    Feed,
    FeedType,
    Message,
    SQLiteStore,
)

dagster = pytest.importorskip("dagster")
adapter = pytest.importorskip("croncierge.dagster")


async def tick(sensor):
    def evaluate():
        with dagster.build_sensor_context() as context:
            result = sensor.evaluate_tick(context)
            assert not result.run_requests
            return result.skip_message

    return await asyncio.to_thread(evaluate)


async def wait_due(store, name, when=None):
    async with asyncio.timeout(5):
        while True:
            for feed, cursor in store.due_polls(when or time.time(), limit=100):
                if feed.name == name:
                    return cursor
            await asyncio.sleep(0.01)


class Options(BaseModel):
    text: str


async def test_dynamic_source_in_sensor_push_and_restart(tmp_path):
    path = tmp_path / "server.db"
    calls = []

    class Posts(Feed):
        async def poll(self, cursor):
            calls.append(cursor)
            return Batch("1", {"one": Message(topic=self.name, message=self.name)})

    custom = FeedType("posts", Options, lambda config: Posts(config.text))
    sensor = adapter.feed_sensor(path, feed_types=[custom])
    assert sensor.default_status == dagster.DefaultSensorStatus.RUNNING
    server = Croncierge(path, scheduler="dagster", feed_types=[custom])
    store = SQLiteStore(path)
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        assert "tick_feeds" not in {tool.name for tool in await client.list_tools()}
        await client.call_tool(
            "create_feed",
            {
                "name": "articles",
                "type": "posts",
                "config": {"text": "example"},
                "inbox": True,
            },
        )
        await wait_due(store, "articles")
        assert calls == []
        subscription = subscribe_events(
            client, FEED_EVENT, {"feeds": ["articles"]}, delivery="push"
        )
        async with aclosing(aiter(subscription)) as stream, asyncio.timeout(8):
            incoming = asyncio.create_task(anext(stream))
            while subscription.cursor is None:
                await asyncio.sleep(0.01)
            assert await tick(sensor) == "1 due, 1 successful."
            event = await incoming
        assert event.data["payload"]["message"] == "example"
        history = await server.list_events("articles")
        assert history.events[0].event_id == event.event_id
        check = (await server.get_feed("articles")).check
        assert check and check.status == "ok"
    restarted = Croncierge(path, scheduler="dagster", feed_types=[custom])
    async with Client(restarted):
        assert (
            await tick(adapter.feed_sensor(path, feed_types=[custom]))
            == "0 due, 0 successful."
        )
        assert calls == [None]
        assert await wait_due(store, "articles", time.time() + 61) == "1"
    async with Client(Croncierge(path, catalog=False)):
        assert not store.due_polls(time.time() + 61, limit=100)


async def test_mixed_intervals_backoff_and_cadence_edit(tmp_path, monkeypatch):
    path = tmp_path / "broker.db"
    server = Croncierge(path, scheduler="dagster")
    store = SQLiteStore(path)
    calls = []

    async def read(self, cursor):
        calls.append(self.name)
        if self.name == "fastmcp-github":
            httpx2.Response(
                429,
                request=httpx2.Request("GET", "https://example.com"),
                headers={"Retry-After": "7200"},
            ).raise_for_status()
        return Batch("baseline")

    monkeypatch.setattr(Feed, "read", read)
    sensor = adapter.feed_sensor(path)
    async with Client(server):
        for name, package, every in [
            ("fastmcp-pypi", "fastmcp", "10m"),
            ("slow", "dagster", "3d"),
        ]:
            await server.create_feed(
                name, type="pypi", config={"package": package, "every": every}
            )
        await server.create_feed(
            "fastmcp-github",
            type="github",
            config={"repository": "PrefectHQ/fastmcp", "every": "30m"},
        )
        await wait_due(store, "fastmcp-github")
        assert await tick(sensor) == "3 due, 2 successful."
        assert sorted(calls) == ["fastmcp-github", "fastmcp-pypi", "slow"]
        check = (await server.get_feed("fastmcp-github")).check
        assert check and check.status == "retrying"
        assert await tick(sensor) == "0 due, 0 successful."

        def names(seconds):
            return {
                f.name for f, _ in store.due_polls(time.time() + seconds, limit=100)
            }

        assert names(1801) == {"fastmcp-pypi"}
        assert names(7201) == {"fastmcp-pypi", "fastmcp-github"}
        assert names(3 * 86400 + 1) == {"fastmcp-pypi", "fastmcp-github", "slow"}
        await server.update_feed("slow", config={"every": "1m"})
        assert await wait_due(store, "slow", time.time() + 61) == "baseline"
        await server.update_feed("fastmcp-pypi", paused=True)
        assert names(601) == {"slow"}
        await server.update_feed("fastmcp-pypi", paused=False)
        assert await wait_due(store, "fastmcp-pypi", time.time() + 601) == "baseline"
        await server.delete_feed("slow")
        assert names(601) == {"fastmcp-pypi"}


async def test_pause_during_read_fences_worker_and_excludes_other_sensor(tmp_path):
    path = tmp_path / "broker.db"
    started, release = Event(), Event()

    class Source(Feed):
        async def poll(self, cursor):
            started.set()
            await asyncio.to_thread(release.wait, 8)
            return Batch("stale", {"stale": Message(topic="test", message="ignore")})

    server = Croncierge(path, scheduler="dagster", feeds=[Source("test")])
    sensor = adapter.feed_sensor(path, feeds=[Source("test")])
    store = SQLiteStore(path)
    async with Client(server):
        await wait_due(store, "test")
        pending = asyncio.create_task(tick(sensor))
        try:
            assert await asyncio.to_thread(started.wait, 5)
            with pytest.raises(RuntimeError, match="already runs"):
                await tick(sensor)
            await server.update_feed("test", paused=True)
        finally:
            release.set()
        assert await pending == "1 due, 0 successful."
        assert not (await server.list_events("test")).events
        assert store.position(store.get("test")) is None


async def test_bad_row_and_one_failed_commit_leave_other_checks_running(
    tmp_path, monkeypatch
):
    path = tmp_path / "broker.db"

    class Source(Feed):
        async def poll(self, cursor):
            await asyncio.sleep(0 if self.name == "broken" else 0.03)
            return Batch("new")

    sources = [Source(name) for name in ("broken", "badrow", "good")]
    server = Croncierge(path, scheduler="dagster", feeds=sources)
    sensor = adapter.feed_sensor(path, feeds=sources)
    store = SQLiteStore(path)
    async with Client(server):
        await wait_due(store, "good")
    with store._transaction(write=True) as db:
        db.execute("UPDATE feeds SET body='invalid' WHERE name='badrow'")
    original = SQLiteStore.record

    def record(self, definition, *args, **kwargs):
        if definition.name == "broken":
            raise OSError("isolated write failure")
        return original(self, definition, *args, **kwargs)

    monkeypatch.setattr(SQLiteStore, "record", record)
    with pytest.raises(RuntimeError, match="Failed to persist or signal 1"):
        await tick(sensor)
    assert store.position(store.get("good")) == "new"
    assert store.position(store.get("broken")) is None


async def test_code_location_requires_explicit_broker_database(tmp_path, monkeypatch):
    sensor = adapter.feed_sensor()
    monkeypatch.delenv("CRONCIERGE_DB", raising=False)
    with pytest.raises(ValueError, match="absolute"):
        await tick(sensor)
    other = tmp_path / "other.db"
    monkeypatch.setenv("CRONCIERGE_DB", str(other))
    with pytest.raises(ValueError, match="Start Croncierge"):
        await tick(sensor)
    assert not other.exists()
    other.touch()
    with pytest.raises(ValueError, match="Start Croncierge"):
        await tick(sensor)
    assert not other.read_bytes()


async def test_disabled_sources_are_revoked_before_serving(tmp_path, monkeypatch):
    path = tmp_path / "broker.db"
    calls = []

    async def read(self, cursor):
        calls.append(self.name)

    monkeypatch.setattr(Feed, "read", read)
    store = SQLiteStore(path)
    from croncierge import get_feed

    original = Croncierge(path, scheduler="dagster", feeds=[get_feed("status/github")])
    async with Client(original):
        await original.create_feed("saved", type="pypi", config={"package": "demo"})
        await wait_due(store, "saved")
        await wait_due(store, "status/github")
    assert len(store.due_polls(time.time(), limit=16)) == 2
    server = Croncierge(path, scheduler="dagster", catalog=False)
    async with Client(server):
        assert not store.due_polls(time.time(), limit=16)
        assert await tick(adapter.feed_sensor(path)) == "0 due, 0 successful."
        assert not calls


async def test_sensor_status_and_backoff_survive_pause_and_local_transfer(
    tmp_path, monkeypatch
):
    path = tmp_path / "broker.db"
    store = SQLiteStore(path)
    calls = []

    async def read(self, cursor):
        calls.append(cursor)
        if cursor is None:
            return Batch("first")
        httpx2.Response(
            429,
            request=httpx2.Request("GET", "https://example.com"),
            headers={"Retry-After": "7200"},
        ).raise_for_status()

    monkeypatch.setattr(Feed, "read", read)
    server = Croncierge(path, scheduler="dagster")
    sensor = adapter.feed_sensor(path)
    async with Client(server):
        await server.create_feed("saved", type="pypi", config={"package": "demo"})
        await wait_due(store, "saved")
        assert await tick(sensor) == "1 due, 1 successful."
        success = (await server.get_feed("saved")).check
        assert success and success.last_success_at
        with store._transaction(write=True) as db:
            db.execute("UPDATE feed_polls SET checked=checked-601")
        assert await tick(sensor) == "1 due, 0 successful."
        await server.update_feed("saved", paused=True)
        check = (await server.get_feed("saved")).check
        assert check and check.status == "retrying"
        assert check.last_success_at == success.last_success_at
        await server.update_feed("saved", paused=False)
        assert await wait_due(store, "saved", time.time() + 7201) == "first"
    local = Croncierge(path)
    async with Client(local), asyncio.timeout(3):
        while True:
            check = (await local.get_feed("saved")).check
            if check and check.status == "retrying":
                break
            await asyncio.sleep(0.01)
        assert calls == [None, "first"]
        assert not store.due_polls(time.time() + 7201, limit=16)
