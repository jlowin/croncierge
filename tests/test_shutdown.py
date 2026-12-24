"""Interrupt a running CLI with a pending alarm, then reopen the same database."""

import asyncio
import os
import signal
import socket
import sys
from contextlib import aclosing, asynccontextmanager
from threading import Event
from typing import Any

import pytest
from fastmcp import Client
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events

from croncierge import FEED_EVENT, MESSAGE_EVENT, Croncierge, Feed, SQLiteStore
from croncierge.definitions import Definition


@asynccontextmanager
async def running_server(tmp_path):
    env = {k: v for k, v in os.environ.items() if not k.startswith("CRONCIERGE_")}
    env.update(CRONCIERGE_TOKEN="shutdown-test", NO_PROXY="127.0.0.1")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    server = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "croncierge.cli",
        "--db",
        "agenda.db",
        "--port",
        str(port),
        env=env,
        cwd=tmp_path,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        async with asyncio.timeout(30):
            while server.returncode is None:
                try:
                    _, writer = await asyncio.open_connection("127.0.0.1", port)
                except OSError:
                    await asyncio.sleep(0.05)
                    continue
                writer.close()
                await writer.wait_closed()
                break
            else:
                pytest.fail((await server.communicate())[0].decode())
            async with Client(
                f"http://127.0.0.1:{port}/mcp",
                auth="shutdown-test",
                extensions=[EventsClientExtension()],
            ) as client:
                yield client
    finally:
        if server.returncode is None:
            server.send_signal(signal.SIGINT)
            try:
                output, _ = await asyncio.wait_for(server.communicate(), 15)
            except TimeoutError:
                server.kill()
                await server.wait()
                raise
            assert b"Traceback" not in output, output.decode()
            assert server.returncode == 0


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX terminal signals")
async def test_ctrl_c_is_quiet_and_preserves_future_alarms(tmp_path):
    async with running_server(tmp_path) as client:
        result = await client.call_tool(
            "create_feed",
            {"name": "review", "type": "clock", "config": {"when": "in 30m"}},
        )
    async with running_server(tmp_path) as restarted:
        listing = await restarted.call_tool("list_feeds", {})
        [summary] = listing.structured_content["result"]
        assert summary["name"] == "review"
        assert summary["status"] == "active"
        assert summary["next_at"] == result.structured_content["next_at"]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX terminal signals")
async def test_restart_materializes_overdue_clock_and_replays_same_durable_event(
    tmp_path,
):
    filters = {"feeds": ["review"]}
    async with running_server(tmp_path) as client:
        cursor = (await poll_events_mcp(client, FEED_EVENT, filters)).cursor
        result = await client.call_tool(
            "create_feed",
            {"name": "review", "type": "clock", "config": {"when": "in 2s"}},
        )
        history = await client.call_tool("list_events", {"feed": "review"})
        assert history.structured_content["events"] == []
    await asyncio.sleep(2.1)
    async with running_server(tmp_path) as restarted:
        async with asyncio.timeout(10):
            while True:
                page = await poll_events_mcp(
                    restarted, FEED_EVENT, filters, cursor=cursor
                )
                if page.events:
                    break
                await asyncio.sleep(0.05)
        [event] = page.events
        assert (
            event.data["payload"]["scheduled_for"]
            == result.structured_content["next_at"]
        )
    async with running_server(tmp_path) as restarted:
        replay = await poll_events_mcp(restarted, FEED_EVENT, filters, cursor=cursor)
        assert replay.events == [event]
        followup = await poll_events_mcp(
            restarted, FEED_EVENT, filters, cursor=replay.cursor
        )
        assert followup.events == []
        assert not (await poll_events_mcp(restarted, FEED_EVENT, filters)).events
        history = await restarted.call_tool("list_events", {"feed": "review"})
        assert [item["event_id"] for item in history.structured_content["events"]] == [
            event.event_id
        ]


@pytest.mark.parametrize(
    ("operation", "event_type"),
    [("clock", "clock.fired"), ("publish", MESSAGE_EVENT)],
)
async def test_subscriber_receives_committed_event_after_caller_cancellation(
    tmp_path, monkeypatch, operation, event_type
):
    entered_write = Event()
    release_write = Event()
    committed = Event()

    def before_write():
        entered_write.set()
        if not release_write.wait(5):
            raise TimeoutError("The test did not release the pending write.")

    class BlockedStore(SQLiteStore):
        def create(self, definition: Definition, *, preview: bool = False):
            before_write()
            result = super().create(definition, preview=preview)
            committed.set()
            return result

        def publish(self, name: str, message: str, **kwargs: Any):
            before_write()
            result = super().publish(name, message, **kwargs)
            committed.set()
            return result

    store = BlockedStore(tmp_path / "broker.db")
    feeds = [Feed("handoff")] if operation == "publish" else []
    server = Croncierge(store=store, feeds=feeds, catalog=False)
    timer = server._broker.timer
    log = server._broker.log
    timer_idle = asyncio.Event()
    subscriber_idle = asyncio.Event()
    timer_wait = timer.changed.wait
    log_wait = log.wait

    async def observe_timer_idle():
        timer_idle.set()
        return await timer_wait()

    async def observe_subscriber_idle(name, cursor, timeout):
        subscriber_idle.set()
        return await log_wait(name, cursor, timeout)

    monkeypatch.setattr(timer.changed, "wait", observe_timer_idle)
    monkeypatch.setattr(log, "wait", observe_subscriber_idle)

    async with (
        asyncio.timeout(8),
        Client(server, extensions=[EventsClientExtension()]) as subscriber,
    ):
        subscription = subscribe_events(
            subscriber, FEED_EVENT, {"feeds": ["handoff"]}, delivery="push"
        )
        async with (
            aclosing(aiter(subscription)) as stream,
            asyncio.TaskGroup() as tasks,
        ):
            incoming = tasks.create_task(anext(stream))
            await timer_idle.wait()
            await subscriber_idle.wait()
            if operation == "clock":
                work = server.create_feed(
                    "handoff", type="clock", config={"when": "in 1s"}
                )
            else:
                work = server.publish("handoff", "committed after cancellation")

            caller = tasks.create_task(work)
            try:
                assert await asyncio.to_thread(entered_write.wait, 3)
                assert not committed.is_set()
                assert caller.cancel()
                # Let asyncio deliver cancellation before unblocking SQLite.
                cancellation_turn = asyncio.Event()
                asyncio.get_running_loop().call_soon(cancellation_turn.set)
                await cancellation_turn.wait()
            finally:
                release_write.set()

            with pytest.raises(asyncio.CancelledError):
                await caller
            assert await asyncio.to_thread(committed.wait, 3)
            async with asyncio.timeout(3):
                delivered = await incoming

    assert delivered.data["feed"] == "handoff"
    assert delivered.data["type"] == event_type
    if operation == "publish":
        assert delivered.data["payload"]["message"] == "committed after cancellation"
