"""Exercise topic messages through the public MCP interface."""

import asyncio
import json
from contextlib import AsyncExitStack, aclosing
from datetime import datetime

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events
from mcp.shared.exceptions import MCPError

from croncierge import EVENT, create_server

MESSAGE_EVENT = "message.published"
TOPIC = "releases"


@pytest.fixture
def server(tmp_path):
    return create_server(tmp_path / "agenda.db")


@pytest.fixture
async def client(server):
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        yield client


async def push(client, event_name, filters, stack, tasks):
    subscription = subscribe_events(client, event_name, filters, delivery="push")
    stream = await stack.enter_async_context(aclosing(aiter(subscription)))
    incoming = tasks.create_task(anext(stream))
    while subscription.cursor is None:
        if incoming.done():
            raise AssertionError("Push stream completed before acquiring a cursor")
        await asyncio.sleep(0.01)
    return incoming, subscription.cursor


async def test_publish_push_and_poll_use_exact_topic_with_no_schedules(server, client):
    async with (
        Client(server) as publisher,
        asyncio.timeout(10),
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        topic_filter = {"topic": TOPIC}
        incoming, cursor = await push(client, MESSAGE_EVENT, topic_filter, stack, tasks)
        case_filter = {"topic": "Releases"}
        case_cursor = (await poll_events_mcp(client, MESSAGE_EVENT, case_filter)).cursor
        other = await publisher.call_tool(
            "publish", {**case_filter, "message": "Wrong case"}
        )
        payload = {
            **topic_filter,
            "message": "  A release is ready.\n",
            "context": {"package": "fastmcp", "versions": [4, None, True]},
        }
        result = await publisher.call_tool("publish", payload)
        event = await incoming
        receipt = result.structured_content
        assert set(receipt) == {"event_id", "topic", "published_at"}
        assert receipt["event_id"] == event.event_id
        assert receipt["topic"] == TOPIC
        assert datetime.fromisoformat(
            receipt["published_at"]
        ) == datetime.fromisoformat(event.timestamp)
        assert event.name == MESSAGE_EVENT and event.data == payload
        polled = await poll_events_mcp(
            client, MESSAGE_EVENT, topic_filter, cursor=cursor
        )
        assert polled.events == [event]
        case_events = await poll_events_mcp(
            client, MESSAGE_EVENT, case_filter, cursor=case_cursor
        )
        assert [item.event_id for item in case_events.events] == [
            other.structured_content["event_id"]
        ]
        assert (await client.call_tool("list_schedules", {})).structured_content == {
            "result": []
        }


async def test_message_and_schedule_subscriptions_keep_colliding_topics_separate(
    server, client
):
    async with (
        Client(server) as publisher,
        asyncio.timeout(10),
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        filters = {"topic": TOPIC}
        message, message_cursor = await push(
            client, MESSAGE_EVENT, filters, stack, tasks
        )
        schedule, schedule_cursor = await push(client, EVENT, filters, stack, tasks)
        published = await publisher.call_tool(
            "publish", {**filters, "message": "One-time message"}
        )
        created = await publisher.call_tool(
            "create_schedule", {**filters, "name": "One-time alarm", "when": "in 1s"}
        )
        message_event = await message
        schedule_event = await schedule
        assert message_event.name == MESSAGE_EVENT
        assert message_event.event_id == published.structured_content["event_id"]
        assert message_event.data == {
            **filters,
            "message": "One-time message",
            "context": {},
        }
        assert schedule_event.name == EVENT
        assert (
            schedule_event.data["schedule_id"]
            == created.structured_content["schedule"]["id"]
        )
        assert (
            await poll_events_mcp(client, EVENT, filters, cursor=schedule_cursor)
        ).events == [schedule_event]
        assert (
            await poll_events_mcp(client, MESSAGE_EVENT, filters, cursor=message_cursor)
        ).events == [message_event]


@pytest.mark.parametrize(
    "arguments",
    [
        {},
        {"topic": ""},
        {"topic": "releases space"},
        {"topic": "r" * 97},
        {"topic": 1},
        {"topic": TOPIC, "schedule_id": "unexpected"},
    ],
)
async def test_message_poll_rejects_invalid_topic_filters(client, arguments):
    with pytest.raises(MCPError):
        await poll_events_mcp(client, MESSAGE_EVENT, arguments)


@pytest.mark.parametrize(
    "changes",
    [
        {"topic": ""},
        {"topic": "/releases"},
        {"topic": "r" * 97},
        {"message": ""},
        {"message": " \t\u2003\n"},
        {"message": "x" * 4097},
        {"context": ["not", "an", "object"]},
        {"context": {"blob": "é" * 8192}},
        {"callback_url": "https://example.invalid"},
    ],
)
async def test_publish_rejects_invalid_arguments_without_emitting(client, changes):
    filters = {"topic": TOPIC}
    cursor = (await poll_events_mcp(client, MESSAGE_EVENT, filters)).cursor
    with pytest.raises(ToolError):
        await client.call_tool("publish", {**filters, "message": "Ready", **changes})
    assert not (
        await poll_events_mcp(client, MESSAGE_EVENT, filters, cursor=cursor)
    ).events


async def test_publish_accepts_bounded_unicode_payload_and_independent_repeats(client):
    topic = "r" * 96
    # The object is exactly 16 KiB in UTF-8 under the shared context encoding.
    context = {"text": "é" * 8186}
    assert len(json.dumps(context, ensure_ascii=False).encode()) == 16384
    arguments = {"topic": topic, "message": "é" * 4096, "context": context}
    cursor = (await poll_events_mcp(client, MESSAGE_EVENT, {"topic": topic})).cursor
    first = await client.call_tool("publish", arguments)
    second = await client.call_tool("publish", arguments)
    first_receipt, second_receipt = first.structured_content, second.structured_content
    assert first_receipt["event_id"] != second_receipt["event_id"]
    events = (
        await poll_events_mcp(client, MESSAGE_EVENT, {"topic": topic}, cursor=cursor)
    ).events
    assert [event.event_id for event in events] == [
        first_receipt["event_id"],
        second_receipt["event_id"],
    ]
    assert [event.data for event in events] == [arguments, arguments]
