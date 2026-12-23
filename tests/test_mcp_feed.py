"""Exercise the relay over real loopback FastMCP streamable HTTP."""

import asyncio
import json
import logging
import sqlite3
from contextlib import AsyncExitStack, aclosing, asynccontextmanager, closing
from typing import cast

import pytest
from fastmcp import Client, FastMCP
from fastmcp_events import (
    EventOccurrence,
    EventsClientExtension,
    EventsExtension,
    poll_events_mcp,
    subscribe_events,
)
from support import serve

from croncierge import EVENT, MESSAGE_EVENT, MCPFeed, Message, create_server

FORWARDED = "io.croncierge/forwarded"
SOURCE = "review-relay"
INCOMING = {"topic": "incoming"}
OUTGOING = {"topic": "reviews"}


def client(url):
    return Client(url, extensions=[EventsClientExtension()])


class ReviewRelay(MCPFeed):
    def transform(self, event: EventOccurrence) -> Message | None:
        assert event.data["context"]["branch"] != "must-not-forward"
        if event.data["context"].get("ready") is not True:
            return None
        return Message(
            topic=OUTGOING["topic"],
            message="Ready for review",
            context={"branch": event.data["context"]["branch"]},
        )


class Upstream:
    def __init__(self):
        self.events = EventsExtension()
        self.events.event(MESSAGE_EVENT)(Message)
        server = FastMCP("Upstream")
        server.add_extension(self.events)
        self.app = server.http_app()
        self.methods: list[str] = []
        self.active: asyncio.Queue[tuple[str | None, str]] = asyncio.Queue()
        self.connections = 0

    @asynccontextmanager
    async def online(self):
        async def app(scope, receive, send):
            await self.trace(scope, receive, send)

        async with serve(app) as (origin, _):
            self.url = origin + "/mcp"
            yield self

    def connect(self):
        self.connections += 1
        return client(self.url)

    def relay(self):
        return ReviewRelay(
            SOURCE, client=self.connect, event=MESSAGE_EVENT, arguments=INCOMING
        )

    async def trace(self, scope, receive, send):
        request = bytearray()
        streamed_from = None
        is_stream = False

        async def read():
            nonlocal streamed_from, is_stream
            frame = await receive()
            if scope["type"] == "http" and frame["type"] == "http.request":
                request.extend(frame.get("body", b""))
                if request and not frame.get("more_body"):
                    rpc = json.loads(request)
                    method = rpc.get("method", "")
                    self.methods.append(method)
                    is_stream = method == "events/stream"
                    if is_stream:
                        streamed_from = rpc["params"].get("cursor")
            return frame

        async def write(frame):
            await send(frame)
            if is_stream and frame["type"] == "http.response.body":
                for line in frame.get("body", b"").splitlines():
                    if b"notifications/events/active" in line and line.startswith(
                        b"data:"
                    ):
                        active = json.loads(line.removeprefix(b"data:"))
                        self.active.put_nowait(
                            (streamed_from, active["params"]["cursor"])
                        )

        await self.app(scope, read, write)

    async def emit(self, event_id, *, ready=True, forwarded=False, branch="fix/review"):
        await self.events.emit(
            Message(
                topic=INCOMING["topic"],
                message="Upstream private text",
                context={"ready": ready, "branch": branch, "private": "source-only"},
            ),
            event_id=event_id,
            meta={FORWARDED: True, "private": "source-only"}
            if forwarded
            else {"private": "source-only"},
        )


def checkpoint(path):
    with closing(sqlite3.connect(path)) as db:
        row = db.execute(
            "SELECT position FROM feed_positions WHERE name = ?", (SOURCE,)
        ).fetchone()
    return row[0] if row else None


async def wait_checkpoint(path, *, old=None):
    while (position := checkpoint(path)) is None or position == old:
        await asyncio.sleep(0.01)
    return position


async def listen(host, event, arguments, stack, tasks):
    subscription = subscribe_events(host, event, arguments, delivery="push")
    stream = await stack.enter_async_context(aclosing(aiter(subscription)))
    incoming = tasks.create_task(anext(stream))
    while subscription.cursor is None:
        if incoming.done():
            raise AssertionError("Push stream ended before becoming ready")
        await asyncio.sleep(0.01)
    return incoming, subscription.cursor


async def test_mcp_feed_projects_upstream_push_to_two_local_clients(tmp_path):
    upstream = Upstream()
    path = tmp_path / "downstream.db"
    async with asyncio.timeout(12), upstream.online():
        await upstream.emit("historical-private-id", branch="old")
        downstream = create_server(path, feeds=[upstream.relay()])
        async with (
            serve(downstream.http_app()) as (origin, _),
            client(origin + "/mcp") as first,
            client(origin + "/mcp") as second,
            AsyncExitStack() as stack,
            asyncio.TaskGroup() as tasks,
        ):
            requested, _ = await upstream.active.get()
            assert requested is None
            left, cursor = await listen(first, MESSAGE_EVENT, OUTGOING, stack, tasks)
            right, _ = await listen(second, MESSAGE_EVENT, OUTGOING, stack, tasks)

            await upstream.emit("omitted-private-id", ready=False)
            await upstream.emit(
                "loop-private-id", forwarded=True, branch="must-not-forward"
            )
            await upstream.emit("selected-private-id")
            first_event, second_event = await left, await right
            assert first_event.event_id == second_event.event_id
            prefix, _, suffix = first_event.event_id.partition(":")
            assert prefix == SOURCE and suffix
            assert "selected-private-id" not in first_event.event_id
            assert (
                first_event.data
                == second_event.data
                == {
                    **OUTGOING,
                    "message": "Ready for review",
                    "context": {"branch": "fix/review"},
                }
            )
            assert first_event.meta is not None
            assert first_event.meta[FORWARDED] is True
            assert "private" not in first_event.meta
            [polled] = (
                await poll_events_mcp(first, MESSAGE_EVENT, OUTGOING, cursor=cursor)
            ).events
            assert polled.event_id == first_event.event_id
            assert upstream.connections == 1
            assert upstream.methods.count("events/stream") == 1
            assert "events/poll" not in upstream.methods

            alarm, _ = await listen(first, EVENT, OUTGOING, stack, tasks)
            created = await second.call_tool(
                "create_schedule",
                {**OUTGOING, "name": "Review reminder", "when": "in 1s"},
            )
            assert (await alarm).data["schedule_id"] == created.structured_content[
                "schedule"
            ]["id"]


async def test_mcp_feed_resumes_from_sqlite_without_replaying_committed_events(
    tmp_path, monkeypatch
):
    upstream = Upstream()
    path = tmp_path / "downstream.db"
    last_forward_started = asyncio.Event()
    allow_last_forward = asyncio.Event()
    emit = EventsExtension.emit

    async def gated_emit(self, payload, **kwargs):
        if (
            isinstance(payload, Message)
            and payload.context.get("branch") == "also-during-downtime"
            and (kwargs.get("meta") or {}).get(FORWARDED)
        ):
            last_forward_started.set()
            await allow_last_forward.wait()
        await emit(self, payload, **kwargs)

    monkeypatch.setattr(EventsExtension, "emit", gated_emit)
    async with asyncio.timeout(12), upstream.online():
        relay = upstream.relay()
        async with (
            serve(create_server(path, feeds=[relay]).http_app()) as (origin, _),
            client(origin + "/mcp") as host,
            AsyncExitStack() as stack,
            asyncio.TaskGroup() as tasks,
        ):
            requested, active = await upstream.active.get()
            assert requested is None
            await upstream.emit("filtered-before-first", ready=False)
            after_skip = await wait_checkpoint(path)
            assert after_skip != active
            incoming, downstream_cursor = await listen(
                host, MESSAGE_EVENT, OUTGOING, stack, tasks
            )
            await upstream.emit("committed-private-id", branch="already-seen")
            original = await incoming
            committed = await wait_checkpoint(path, old=after_skip)

        # Upstream stays online while the downstream event log is replaced.
        await upstream.emit("offline-private-id", branch="during-downtime")
        await upstream.emit("offline-private-id-two", branch="also-during-downtime")
        restarted = create_server(path, feeds=[upstream.relay()])
        async with (
            serve(restarted.http_app()) as (origin, _),
            client(origin + "/mcp") as host,
        ):
            requested, _ = await upstream.active.get()
            assert requested == committed
            await last_forward_started.wait()
            try:
                assert checkpoint(path) == committed
            finally:
                allow_last_forward.set()
            resumed = await wait_checkpoint(path, old=committed)
            replay = await poll_events_mcp(
                host, MESSAGE_EVENT, OUTGOING, cursor=downstream_cursor
            )
            assert replay.truncated
            assert [event.data["context"]["branch"] for event in replay.events] == [
                "during-downtime",
                "also-during-downtime",
            ]
            assert original.event_id not in {event.event_id for event in replay.events}

            # An explicit upstream retry is distinct from replaying a
            # committed item on reconnect. It keeps the original relay ID.
            await upstream.emit("committed-private-id", branch="already-seen")
            await wait_checkpoint(path, old=resumed)
            [retried] = (
                await poll_events_mcp(
                    host, MESSAGE_EVENT, OUTGOING, cursor=replay.cursor
                )
            ).events
            assert retried.event_id == original.event_id
            assert upstream.connections == 2
            assert upstream.methods.count("events/stream") == 2
            assert "events/poll" not in upstream.methods


@pytest.mark.parametrize(
    ("raises", "diagnostic"),
    [(False, "can only forward a Message"), (True, "transform failed (RuntimeError)")],
)
async def test_bad_relay_transform_does_not_emit_or_advance_checkpoint(
    tmp_path, caplog, raises, diagnostic
):
    sensitive = "upstream-detail-that-must-stay-private"

    class BrokenRelay(ReviewRelay):
        def transform(self, event: EventOccurrence) -> Message | None:
            if event.data["context"]["branch"] == sensitive:
                if raises:
                    raise RuntimeError(event.data["context"]["branch"])
                return cast(Message, event.data)
            return super().transform(event)

    upstream = Upstream()
    path = tmp_path / "downstream.db"
    logger = logging.getLogger("fastmcp.fastmcp_events.source")
    logger.addHandler(caplog.handler)
    try:
        async with asyncio.timeout(12), upstream.online():
            relay = BrokenRelay(
                SOURCE, client=upstream.connect, event=MESSAGE_EVENT, arguments=INCOMING
            )
            async with (
                serve(create_server(path, feeds=[relay]).http_app()) as (origin, _),
                client(origin + "/mcp") as host,
            ):
                await upstream.active.get()
                subscribe_cursor = (
                    await poll_events_mcp(host, MESSAGE_EVENT, OUTGOING)
                ).cursor
                await upstream.emit("ignored", ready=False)
                committed = await wait_checkpoint(path)
                await upstream.emit("bad-result", branch=sensitive)

                resumed, _ = await upstream.active.get()
                assert resumed == checkpoint(path) == committed
                assert not (
                    await poll_events_mcp(
                        host, MESSAGE_EVENT, OUTGOING, cursor=subscribe_cursor
                    )
                ).events
    finally:
        logger.removeHandler(caplog.handler)
    assert diagnostic in caplog.text
    assert sensitive not in caplog.text


def test_mcp_feed_rejects_async_transform_at_construction():
    async def transform(self, event: EventOccurrence) -> Message | None:
        return None

    invalid = type("AsyncRelay", (MCPFeed,), {"transform": transform})
    with pytest.raises(TypeError, match="transform must be synchronous"):
        invalid(SOURCE, client=lambda: client(FastMCP("Unused")), event=MESSAGE_EVENT)
