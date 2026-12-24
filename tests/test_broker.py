"""Exercise message delivery, aggregation and history over MCP."""

import asyncio
import json
from contextlib import aclosing
from datetime import datetime

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events

from croncierge import FEED_EVENT, create_server

MESSAGE_EVENT = "message.published"


@pytest.fixture
def server(tmp_path):
    return create_server(tmp_path / "broker.db", catalog=False)


@pytest.fixture
async def client(server):
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        yield client


async def call(client, tool, **arguments):
    return (await client.call_tool(tool, arguments)).structured_content


async def test_published_envelope_matches_push_and_exact_case_poll(server, client):
    async with Client(server) as publisher, asyncio.timeout(10):
        await call(publisher, "create_feed", name="releases")
        await call(publisher, "create_feed", name="Releases")
        filters = {"feeds": ["releases"], "types": [MESSAGE_EVENT]}
        other_filter = {"feeds": ["Releases"]}
        other_cursor = (await poll_events_mcp(client, FEED_EVENT, other_filter)).cursor
        subscription = subscribe_events(client, FEED_EVENT, filters, delivery="push")
        async with (
            aclosing(aiter(subscription)) as stream,
            asyncio.TaskGroup() as tasks,
        ):
            incoming = tasks.create_task(anext(stream))
            while subscription.cursor is None:
                assert not incoming.done()
                await asyncio.sleep(0.01)
            cursor = subscription.cursor
            other = await call(publisher, "publish", feed="Releases", message="Ignored")
            payload = {
                "message": "  A release is ready.\n",
                "context": {"package": "fastmcp", "versions": [4, None, True]},
            }
            receipt = await call(publisher, "publish", feed="releases", **payload)
            event = await incoming
        assert set(receipt) == {"event_id", "timestamp", "data"}
        assert receipt["event_id"] == event.event_id
        assert datetime.fromisoformat(receipt["timestamp"]) == datetime.fromisoformat(
            event.timestamp
        )
        assert event.name == FEED_EVENT
        assert (
            event.data
            == receipt["data"]
            == {
                "feed": "releases",
                "type": MESSAGE_EVENT,
                "payload": payload,
            }
        )
        polled = await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
        assert polled.events == [event]
        case_events = await poll_events_mcp(
            client, FEED_EVENT, other_filter, cursor=other_cursor
        )
        assert [item.event_id for item in case_events.events] == [other["event_id"]]


@pytest.mark.parametrize(
    "changes",
    [
        {"feed": ""},
        {"feed": "/releases"},
        {"feed": "r" * 97},
        {"feed": "missing"},
        {"message": ""},
        {"message": " \t\u2003\n"},
        {"message": "x" * 4097},
        {"context": ["not", "an", "object"]},
        {"context": {"blob": "é" * 8192}},
        {"callback_url": "https://example.invalid"},
    ],
)
async def test_publish_rejects_invalid_arguments_without_emitting(client, changes):
    await call(client, "create_feed", name="releases")
    filters = {"all": True}
    cursor = (await poll_events_mcp(client, FEED_EVENT, filters)).cursor
    with pytest.raises(ToolError):
        await call(
            client, "publish", **({"feed": "releases", "message": "Ready"} | changes)
        )
    assert not (
        await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
    ).events


@pytest.mark.parametrize("destination", ["alarm", "combined", "paused"])
async def test_only_active_topics_accept_publication(client, destination):
    await call(client, "create_feed", name="paused")
    await call(client, "update_feed", name="paused", paused=True)
    await call(
        client, "create_feed", name="alarm", type="clock", config={"when": "in 1h"}
    )
    await call(
        client,
        "create_feed",
        name="combined",
        type="aggregate",
        config={"sources": ["paused"]},
    )
    with pytest.raises(ToolError):
        await call(client, "publish", feed=destination, message="Ready")
    assert (await call(client, "list_events", feed=destination))["events"] == []


async def test_history_pages_independent_repeats_with_bounded_unicode_payload(client):
    topic = "r" * 96
    await call(client, "create_feed", name=topic)
    await call(client, "create_feed", name="other")
    context = {"text": "é" * 8186}
    assert len(json.dumps(context, ensure_ascii=False).encode()) == 16384
    args = {"feed": topic, "message": "é" * 4096, "context": context}
    first = await call(client, "publish", **args)
    second = await call(client, "publish", **args)
    assert first["event_id"] != second["event_id"]
    first_page = await call(client, "list_events", feed=topic, limit=1)
    assert first_page["events"] == [first]
    cursor = first_page["next_cursor"]
    assert cursor
    with pytest.raises(ToolError):
        await call(client, "list_events", feed="other", after=cursor)
    next_page = await call(client, "list_events", feed=topic, limit=1, after=cursor)
    assert next_page == {"events": [second], "next_cursor": None}


async def test_aggregate_inbox_keeps_forwarded_event_after_source_deletion(client):
    await call(client, "create_feed", name="source")
    await call(client, "publish", feed="source", message="Before aggregation")
    inbox = await call(
        client,
        "create_feed",
        name="inbox",
        type="aggregate",
        inbox=True,
        config={"sources": ["source"]},
    )
    assert inbox["inbox"] is True
    assert inbox["publishable"] is False
    assert set(inbox["events"]) == {MESSAGE_EVENT}
    assert (await call(client, "list_events", feed="inbox"))["events"] == []
    start = await poll_events_mcp(client, FEED_EVENT, {"feeds": ["inbox"]})
    original = await call(client, "publish", feed="source", message="Keep this")
    native = await poll_events_mcp(
        client, FEED_EVENT, {"feeds": ["inbox"]}, cursor=start.cursor
    )
    assert (await client.call_tool("delete_feed", {"name": "source"})).data is True
    [copy] = (await call(client, "list_events", feed="inbox"))["events"]
    assert copy["event_id"] != original["event_id"]
    assert copy["data"] == {**original["data"], "feed": "inbox", "source": "source"}
    [received] = native.events
    assert received.event_id == copy["event_id"]
    assert received.data == copy["data"]
    for expected in (True, False):
        deletion = await client.call_tool(
            "delete_event", {"feed": "inbox", "event_id": copy["event_id"]}
        )
        assert deletion.data is expected
    assert (await call(client, "list_events", feed="inbox"))["events"] == []


async def test_delete_event_rejects_regular_feed(client):
    await call(client, "create_feed", name="regular")
    event = await call(client, "publish", feed="regular", message="Keep this")
    with pytest.raises(ToolError):
        await call(client, "delete_event", feed="regular", event_id=event["event_id"])
    assert (await call(client, "list_events", feed="regular"))["events"] == [event]


async def test_rejects_aggregate_dependencies_that_are_missing_or_cyclic(client):
    with pytest.raises(ToolError):
        await call(
            client,
            "create_feed",
            name="a",
            type="aggregate",
            config={"sources": ["missing"]},
        )
    await call(client, "create_feed", name="a")
    await call(
        client, "create_feed", name="b", type="aggregate", config={"sources": ["a"]}
    )
    await call(
        client, "create_feed", name="c", type="aggregate", config={"sources": ["b"]}
    )
    with pytest.raises(ToolError):
        await call(client, "update_feed", name="b", config={"sources": ["c"]})
    assert (await call(client, "get_feed", name="b"))["config"] == {"sources": ["a"]}
