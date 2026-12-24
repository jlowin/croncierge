"""Exercise the SQLite broker log through real in-memory MCP events."""

import asyncio
from contextlib import aclosing
from datetime import UTC, datetime, timedelta

import pytest
from fastmcp import Client, FastMCP
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events

from croncierge.definitions import Definition
from croncierge.events import FEED_EVENT, FeedEvent, FeedEvents
from croncierge.log import BrokerLog
from croncierge.messages import MESSAGE_EVENT
from croncierge.sqlite import SQLiteStore

ALL = {"all": True}


def connect(store):
    server = FastMCP("Broker log tests")
    log = BrokerLog(store)
    events = FeedEvents(log=log)
    server.add_extension(events)
    return Client(server, extensions=[EventsClientExtension()]), log, events


def topic(store, name, *, now, inbox=False, retention=None):
    definition = Definition.create(name, inbox=inbox, retention=retention, now=now)
    return store.create(definition)


async def test_native_push_wakes_after_commit_and_notify(tmp_path, monkeypatch):
    store = SQLiteStore(tmp_path / "broker.db")
    now = datetime.now(UTC)
    topic(store, "updates", now=now)
    client, log, _ = connect(store)
    waiting = asyncio.Event()
    awakened = asyncio.Event()
    original_wait = log.wait

    async def observe_wait(name, cursor, timeout):
        waiting.set()
        arrived = await original_wait(name, cursor, timeout)
        if arrived:
            awakened.set()
        return arrived

    monkeypatch.setattr(log, "wait", observe_wait)

    async with client, asyncio.timeout(5):
        subscription = subscribe_events(
            client, FEED_EVENT, {"feeds": ["updates"]}, delivery="push"
        )
        async with (
            aclosing(aiter(subscription)) as stream,
            asyncio.TaskGroup() as tasks,
        ):
            incoming = tasks.create_task(anext(stream))
            await waiting.wait()
            assert not incoming.done()

            committed = store.publish("updates", "ready", now=now)
            log.notify()
            event = await incoming

    assert awakened.is_set()
    assert event.event_id == committed.event_id
    assert event.data == {
        "feed": "updates",
        "type": MESSAGE_EVENT,
        "payload": {"message": "ready", "context": {}},
    }


async def test_poll_resumes_after_reopen_across_deleted_and_expired_entries(tmp_path):
    path = tmp_path / "broker.db"
    store = SQLiteStore(path)
    now = datetime.now(UTC)
    topic(store, "inbox", inbox=True, now=now)
    topic(store, "short-lived", retention="1s", now=now)
    topic(store, "updates", now=now)

    store.publish("updates", "before subscription", now=now)
    first_client, _, _ = connect(store)
    async with first_client:
        start = await poll_events_mcp(first_client, FEED_EVENT, ALL)
    assert not start.events and start.cursor is not None

    deleted = store.publish("inbox", "deleted", now=now)
    assert store.delete_event("inbox", deleted.event_id)
    store.publish("short-lived", "expired", now=now - timedelta(days=1))
    wanted = [
        store.publish("updates", message, now=now).event_id
        for message in ("first", "second", "third")
    ]

    second_client, _, _ = connect(SQLiteStore(path))
    received = []
    cursor = start.cursor
    async with second_client:
        fresh = await poll_events_mcp(second_client, FEED_EVENT, ALL)
        assert not fresh.events and fresh.cursor != start.cursor
        for _ in wanted:
            page = await poll_events_mcp(
                second_client, FEED_EVENT, ALL, cursor=cursor, max_events=1
            )
            assert len(page.events) == 1
            received.append(page.events[0].event_id)
            if cursor == start.cursor:
                assert page.truncated
            cursor = page.cursor
        tail = await poll_events_mcp(second_client, FEED_EVENT, ALL, cursor=cursor)
        assert not tail.events and tail.cursor == fresh.cursor
    assert received == wanted


@pytest.mark.parametrize(
    ("feed_name", "event_type", "source", "expected"),
    [
        ("updates", "clock.fired", None, "Only direct topic messages"),
        ("updates", MESSAGE_EVENT, "forged", "Only direct topic messages"),
        ("clock", MESSAGE_EVENT, None, "Publish requires an active, publishable feed"),
        ("paused", MESSAGE_EVENT, None, "Publish requires an active, publishable feed"),
    ],
)
async def test_emit_rejects_ineligible_publications(
    tmp_path, feed_name, event_type, source, expected
):
    now = datetime.now(UTC)
    store = SQLiteStore(tmp_path / "broker.db")
    topic(store, "updates", now=now)
    store.create(
        Definition.create("clock", type="clock", config={"when": "in 1h"}, now=now)
    )
    paused = topic(store, "paused", now=now)
    store.replace(paused, paused.update(paused=True, now=now))

    client, _, events = connect(store)
    async with client:
        start = await poll_events_mcp(client, FEED_EVENT, ALL)
        with pytest.raises(ValueError, match=expected):
            await events.emit(
                FeedEvent(
                    feed=feed_name,
                    type=event_type,
                    source=source,
                    payload={"message": "rejected"},
                )
            )
        end = await poll_events_mcp(client, FEED_EVENT, ALL, cursor=start.cursor)
    assert not end.events and end.cursor == start.cursor


async def test_emit_persists_message_and_preserves_custom_id(tmp_path):
    now = datetime.now(UTC)
    store = SQLiteStore(tmp_path / "broker.db")
    topic(store, "updates", now=now)
    client, _, events = connect(store)
    async with client:
        start = await poll_events_mcp(client, FEED_EVENT, ALL)
        await events.emit(
            FeedEvent(feed="updates", type=MESSAGE_EVENT, payload={"message": "hello"}),
            event_id="caller-id",
        )
        result = await poll_events_mcp(client, FEED_EVENT, ALL, cursor=start.cursor)

    [event] = result.events
    assert event.event_id == "caller-id"
    assert event.data["payload"] == {"message": "hello", "context": {}}
    assert [entry.event_id for entry in store.history("updates", now=now).events] == [
        "caller-id"
    ]
