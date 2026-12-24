"""Exercise independent feed reads and cursor recovery with real MCP clients."""

import asyncio
from contextlib import AsyncExitStack, aclosing

import pytest
from fastmcp import Client
from fastmcp_events import (
    EventsClientExtension,
    EventsExtension,
    list_events,
    poll_events_mcp,
    subscribe_events,
)
from pydantic import BaseModel

from croncierge import EVENT, Batch, Message, create_server, feed

MESSAGE_EVENT = "message.published"
REVIEWS = {"topic": "reviews"}


class Upstream:
    """Let a test observe each poll and release its response independently."""

    def __init__(self):
        self.requests: asyncio.Queue[str | None] = asyncio.Queue()
        self.responses: asyncio.Queue[Batch | None] = asyncio.Queue()

    async def poll(self, cursor: str | None) -> Batch | None:
        self.requests.put_nowait(cursor)
        return await self.responses.get()

    def reply(self, batch: Batch | None) -> None:
        self.responses.put_nowait(batch)


def client(server):
    return Client(server, extensions=[EventsClientExtension()])


async def next_push(client, event, arguments, stack, tasks):
    subscription = subscribe_events(client, event, arguments, delivery="push")
    stream = await stack.enter_async_context(aclosing(aiter(subscription)))
    incoming = tasks.create_task(anext(stream))
    while subscription.cursor is None:
        if incoming.done():
            raise AssertionError("Push stream completed without becoming ready")
        await asyncio.sleep(0.01)
    return incoming, subscription.cursor


async def test_feed_read_checks_once_per_call_without_server():
    message = Message(topic="reviews", message="Ready")
    cursors = []

    @feed("reviews", every=60)
    async def reviews(cursor: str | None) -> Batch:
        cursors.append(cursor)
        return Batch(cursor="next", events={"review-1": message})

    batch = await reviews.read(None)
    assert batch is not None
    assert batch.cursor == "next"
    assert batch.events == {"review-1": message}
    assert cursors == [None]

    assert await reviews.read(batch.cursor) is None
    assert cursors == [None, "next"]


async def test_feed_read_rejects_empty_new_cursor():
    @feed("reviews", every=60)
    async def reviews(cursor: str | None) -> Batch:
        return Batch(cursor="")

    with pytest.raises(ValueError, match="nonempty string cursor"):
        await reviews.read("previous")


async def test_one_poller_fans_out_to_two_clients_with_direct_messages(tmp_path):
    upstream = Upstream()

    @feed("reviews", every=0.05)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    server = create_server(tmp_path / "agenda.db", feeds=[reviews])
    async with (
        asyncio.timeout(10),
        client(server) as first,
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        # The feed starts while connected, before either client asks for any events.
        assert await upstream.requests.get() is None
        async with client(server) as second:
            direct, first_cursor = await next_push(
                first, MESSAGE_EVENT, REVIEWS, stack, tasks
            )
            second_cursor = (
                await poll_events_mcp(second, MESSAGE_EVENT, REVIEWS)
            ).cursor
            direct_result = await second.call_tool(
                "publish", {**REVIEWS, "message": "Review requested"}
            )
            assert (await direct).event_id == direct_result.structured_content[
                "event_id"
            ]
            feed_event, _ = await next_push(first, MESSAGE_EVENT, REVIEWS, stack, tasks)
            assert upstream.requests.empty()

            upstream.reply(
                Batch(
                    cursor="next",
                    events={"item-1": Message(topic=REVIEWS["topic"], message="Ready")},
                )
            )
            assert await upstream.requests.get() == "next"
            assert (await feed_event).event_id == "reviews:item-1"
            assert upstream.requests.empty()
            for host, cursor in ((first, first_cursor), (second, second_cursor)):
                batch = await poll_events_mcp(
                    host, MESSAGE_EVENT, REVIEWS, cursor=cursor
                )
                assert [event.event_id for event in batch.events] == [
                    direct_result.structured_content["event_id"],
                    "reviews:item-1",
                ]
                assert batch.events[-1].data == {
                    **REVIEWS,
                    "message": "Ready",
                    "context": {},
                }


async def test_baseline_cursor_survives_restart_and_none_keeps_it(tmp_path):
    upstream = Upstream()

    @feed("reviews", every=0.05)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    path = tmp_path / "agenda.db"
    async with asyncio.timeout(10):
        async with client(create_server(path, feeds=[reviews])) as first:
            assert await upstream.requests.get() is None
            initial = (await poll_events_mcp(first, MESSAGE_EVENT, REVIEWS)).cursor
            upstream.reply(Batch(cursor="initial"))
            assert await upstream.requests.get() == "initial"
            upstream.reply(None)
            assert await upstream.requests.get() == "initial"
            assert not (
                await poll_events_mcp(first, MESSAGE_EVENT, REVIEWS, cursor=initial)
            ).events

            latest = Batch(
                cursor="processed",
                events={"original": Message(topic=REVIEWS["topic"], message="Ready")},
            )
            upstream.reply(latest)
            assert await upstream.requests.get() == "processed"
            upstream.reply(latest)
            assert await upstream.requests.get() == "processed"
            [original] = (
                await poll_events_mcp(first, MESSAGE_EVENT, REVIEWS, cursor=initial)
            ).events
            assert original.event_id == "reviews:original"

        async with client(create_server(path, feeds=[reviews])) as restarted:
            assert await upstream.requests.get() == "processed"
            resumed = await poll_events_mcp(
                restarted, MESSAGE_EVENT, REVIEWS, cursor=initial
            )
            assert not resumed.events
            assert resumed.truncated

            # If the source replays an item after restart, consumers can
            # recognize its original event ID even with a new batch cursor.
            upstream.reply(Batch(cursor="overlap", events=latest.events))
            assert await upstream.requests.get() == "overlap"
            [replay] = (
                await poll_events_mcp(
                    restarted, MESSAGE_EVENT, REVIEWS, cursor=resumed.cursor
                )
            ).events
            assert replay.event_id == original.event_id


async def test_emit_failure_retries_from_old_cursor_without_stalling_timer(
    tmp_path, monkeypatch
):
    upstream = Upstream()

    @feed("reviews", every=0.05)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    emit = EventsExtension.emit
    attempts: list[str] = []

    async def failing_once(self, payload, *, event_id=None, **kwargs):
        if event_id == "reviews:second":
            attempts.append(event_id)
            if len(attempts) == 1:
                raise RuntimeError("temporary event sink failure")
        return await emit(self, payload, event_id=event_id, **kwargs)

    # Fail at the SDK emit boundary after the first event in a two-item batch.
    monkeypatch.setattr(EventsExtension, "emit", failing_once)
    server = create_server(tmp_path / "agenda.db", feeds=[reviews])
    async with (
        asyncio.timeout(12),
        client(server) as host,
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        assert await upstream.requests.get() is None
        upstream.reply(Batch(cursor="previous", events={}))
        assert await upstream.requests.get() == "previous"
        batch = Batch(
            cursor="committed",
            events={
                "first": Message(topic=REVIEWS["topic"], message="First review"),
                "second": Message(topic=REVIEWS["topic"], message="Second review"),
            },
        )
        upstream.reply(batch)
        assert await upstream.requests.get() == "previous"
        assert attempts == ["reviews:second"]

        alarm, _ = await next_push(host, EVENT, REVIEWS, stack, tasks)
        schedule = await host.call_tool(
            "create_schedule",
            {**REVIEWS, "name": "While retry is blocked", "when": "in 1s"},
        )
        assert (await alarm).data["schedule_id"] == schedule.structured_content[
            "schedule"
        ]["id"]

        upstream.reply(batch)
        assert await upstream.requests.get() == "committed"
        assert attempts == ["reviews:second", "reviews:second"]


class Change(BaseModel):
    component: str
    revision: int

    def for_subscription(self, component: str) -> "Change | None":
        return self if self.component == component else None


async def test_custom_feed_delivers_typed_exact_filter(tmp_path):
    upstream = Upstream()

    @feed("component.changed", every=0.05, model=Change)
    async def changes(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    server = create_server(tmp_path / "agenda.db", feeds=[changes])
    async with (
        asyncio.timeout(10),
        client(server) as host,
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        assert await upstream.requests.get() is None
        discovered = {event.name: event for event in await list_events(host)}
        assert set(discovered) == {EVENT, MESSAGE_EVENT, "component.changed"}
        event = discovered["component.changed"]
        assert event.input_schema["required"] == ["component"]
        assert event.input_schema["properties"]["component"]["type"] == "string"

        incoming, _ = await next_push(
            host, event.name, {"component": "timer"}, stack, tasks
        )
        upstream.reply(
            Batch(
                cursor="next",
                events={
                    "Docs": Change(component="docs", revision=2),
                    "Timer": Change(component="timer", revision=3),
                },
            )
        )
        received = await incoming
        assert received.name == event.name
        assert received.event_id == "component.changed:Timer"
        assert received.data == {"component": "timer", "revision": 3}


@pytest.mark.parametrize(
    "invalid",
    [
        {"item": Change(component="timer", revision=1)},
        {"": Message(topic=REVIEWS["topic"], message="Ready")},
    ],
)
async def test_malformed_item_does_not_advance_cursor_or_emit(
    tmp_path, invalid: dict[str, BaseModel]
):
    upstream = Upstream()

    @feed("reviews", every=0.05)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    async with (
        asyncio.timeout(10),
        client(create_server(tmp_path / "agenda.db", feeds=[reviews])) as host,
    ):
        assert await upstream.requests.get() is None
        cursor = (await poll_events_mcp(host, MESSAGE_EVENT, REVIEWS)).cursor
        upstream.reply(
            Batch(
                cursor="bad",
                events={
                    "otherwise-valid": Message(topic=REVIEWS["topic"], message="Ready"),
                    **invalid,
                },
            )
        )
        assert await upstream.requests.get() is None
        assert not (
            await poll_events_mcp(host, MESSAGE_EVENT, REVIEWS, cursor=cursor)
        ).events


async def no_change(cursor: str | None) -> Batch | None:
    return None


@pytest.mark.parametrize("interval", [0, -1, True, float("inf"), float("nan")])
def test_feed_requires_positive_finite_interval(interval):
    with pytest.raises(ValueError):
        feed("reviews", every=interval)(no_change)


@pytest.mark.parametrize("name", ["schedule.fired", "message.published"])
def test_feed_rejects_reserved_names(tmp_path, name):
    with pytest.raises(ValueError):
        declared = feed(name, every=0.05, model=Change)(no_change)
        create_server(tmp_path / "agenda.db", feeds=[declared])


def test_server_rejects_duplicate_source_names(tmp_path):
    first = feed("reviews", every=0.05)(no_change)
    duplicate = feed("reviews", every=1)(no_change)
    with pytest.raises(ValueError):
        create_server(tmp_path / "agenda.db", feeds=[first, duplicate])
