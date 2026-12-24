"""Exercise CLI trust boundaries and live, authenticated HTTP connections."""

import asyncio
import sys
from contextlib import aclosing

import httpx
import pytest
from cryptography.fernet import Fernet
from fastmcp import Client
from fastmcp_events import (
    EventOccurrence,
    EventsClientExtension,
    list_events,
    subscribe_events,
)
from support import serve

from croncierge import FEED_EVENT
from croncierge.cli import main


@pytest.fixture(autouse=True)
def isolated_cli(monkeypatch):
    monkeypatch.delenv("CRONCIERGE_TOKEN", raising=False)
    monkeypatch.delenv("CRONCIERGE_WEBHOOK_KEY", raising=False)


@pytest.mark.parametrize(
    ("args", "token", "message"),
    [
        (["--host", "0.0.0.0"], None, "CRONCIERGE_TOKEN"),
        (["--webhook-origin", "https://example.org"], None, "CRONCIERGE_TOKEN"),
        (["--webhook-origin", "https://example.org"], "test", "CRONCIERGE_WEBHOOK_KEY"),
        (["--stdio"], "test", "Use HTTP"),
        (["--stdio", "--webhook-origin", "https://example.org"], None, "Use HTTP"),
    ],
)
def test_refuses_unsafe_transport_before_opening_storage(
    tmp_path, monkeypatch, capsys, args, token, message
):
    path = tmp_path / "agenda.db"
    if token:
        monkeypatch.setenv("CRONCIERGE_TOKEN", token)
    monkeypatch.setattr(sys, "argv", ["croncierge", "--db", str(path), *args])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    assert message in capsys.readouterr().err
    assert not path.exists()


async def test_cli_loads_webhook_settings_and_defaults_to_loopback(
    tmp_path, monkeypatch
):
    path = tmp_path / "agenda.db"
    monkeypatch.setenv("CRONCIERGE_TOKEN", "operator")
    monkeypatch.setenv("CRONCIERGE_WEBHOOK_KEY", Fernet.generate_key().decode())
    monkeypatch.setattr(
        sys,
        "argv",
        ["croncierge", "--db", str(path), "--webhook-origin", "https://example.org"],
    )
    launched = []

    def run(server, **options):
        launched.append((server, options))

    # Capture only the blocking process launcher. Serve the assembled app on a free port.
    monkeypatch.setattr("fastmcp.FastMCP.run", run)
    main()
    [(server, options)] = launched
    assert (options["host"], options["port"], options["transport"]) == (
        "127.0.0.1",
        8765,
        "http",
    )
    assert path.with_name("agenda.db.webhooks").is_dir()
    async with (
        serve(server.http_app()) as (url, _),
        Client(
            url + "/mcp", auth="operator", extensions=[EventsClientExtension()]
        ) as host,
    ):
        events = {event.name: event for event in await list_events(host)}
        assert set(events) == {FEED_EVENT}
        assert set(events[FEED_EVENT].delivery) == {"webhook", "push", "poll"}


@pytest.fixture
async def authenticated_endpoint(tmp_path, monkeypatch):
    monkeypatch.setenv("CRONCIERGE_TOKEN", "operator")
    monkeypatch.setattr(
        sys, "argv", ["croncierge", "--db", str(tmp_path / "agenda.db")]
    )
    apps = []
    monkeypatch.setattr(
        "fastmcp.FastMCP.run", lambda server, **_: apps.append(server.http_app())
    )
    main()
    async with serve(apps[0]) as (url, _):
        yield url + "/mcp"


async def test_http_worker_receives_the_callers_data_after_disconnect(
    authenticated_endpoint,
):
    endpoint = authenticated_endpoint
    async with asyncio.timeout(15):
        async with httpx.AsyncClient(trust_env=False) as http:
            for headers in ({}, {"Authorization": "Bearer wrong"}):
                assert (
                    await http.post(endpoint, headers=headers, json={})
                ).status_code == 401
        async with Client(
            endpoint, auth="operator", extensions=[EventsClientExtension()]
        ) as worker:
            sub = subscribe_events(
                worker, FEED_EVENT, {"feeds": ["release"]}, delivery="push"
            )
            async with aclosing(aiter(sub)) as stream, asyncio.TaskGroup() as tasks:
                incoming = tasks.create_task(anext(stream))
                while sub.cursor is None:
                    assert not incoming.done()
                    await asyncio.sleep(0.01)
                data = {
                    "note": "Check the release report.",
                    "context": {"build": 61, "regions": ["us", "eu"]},
                }
                async with Client(endpoint, auth="operator") as caller:
                    receipt = await caller.call_tool(
                        "create_feed",
                        {
                            "name": "release",
                            "type": "clock",
                            "config": {**data, "when": "in 2s"},
                        },
                    )
                assert not caller.is_connected()
                assert not incoming.done()
                event = await incoming
                assert event.name == FEED_EVENT
                assert event.data == {
                    "feed": "release",
                    "type": "clock.fired",
                    "payload": {
                        **data,
                        "scheduled_for": receipt.structured_content["next_at"],
                    },
                }
                completed = await worker.call_tool("get_feed", {"name": "release"})
                assert completed.structured_content["status"] == "completed"
                history = await worker.call_tool("list_events", {"feed": "release"})
                assert [
                    item["event_id"] for item in history.structured_content["events"]
                ] == [event.event_id]


@pytest.mark.parametrize(
    "arguments",
    [
        [],
        ["reviews", "--all"],
        ["--all", "--type", "message.published"],
        ["--all", "--kind", "release"],
        ["reviews", "--url", "http://user:secret@127.0.0.1:8765/mcp"],
        ["reviews", "--url", "http://example.invalid/mcp"],
    ],
)
def test_listen_rejects_unsafe_or_missing_selectors_before_connecting(
    monkeypatch, capsys, arguments
):
    async def unexpected_connection(*args, **kwargs):
        pytest.fail("Invalid arguments must be rejected before connecting")

    monkeypatch.setattr(Client, "__aenter__", unexpected_connection)
    monkeypatch.setattr(sys, "argv", ["croncierge", "listen", *arguments])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    assert "error" in capsys.readouterr().err.lower()


async def test_listen_waits_for_authenticated_stream_then_prints_one_matching_event(
    authenticated_endpoint,
):
    endpoint = authenticated_endpoint
    async with asyncio.timeout(15), Client(endpoint, auth="operator") as caller:
        for name in ("reviews", "builds", "ignored"):
            await caller.call_tool("create_feed", {"name": name})
        listener = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "croncierge.cli",
            "listen",
            "reviews",
            "builds",
            "--url",
            endpoint,
            "--type",
            "message.published",
            "--type",
            "clock.fired",
            "--once",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        assert listener.stderr is not None
        try:
            while line := await listener.stderr.readline():
                if line.startswith(b"Listening"):
                    break
            else:
                pytest.fail("Listener exited before its push stream was ready")
            await caller.call_tool(
                "publish", {"feed": "ignored", "message": "Should never print"}
            )
            expected = await caller.call_tool(
                "publish",
                {"feed": "builds", "message": "Ready", "context": {"branch": "main"}},
            )
            output, errors = await listener.communicate()
            assert listener.returncode == 0, errors.decode()
            event = EventOccurrence.model_validate_json(output)
            receipt = expected.structured_content
            assert receipt is not None
            assert event.name == FEED_EVENT
            assert event.event_id == receipt["event_id"]
            assert event.data == receipt["data"]
        finally:
            if listener.returncode is None:
                listener.terminate()
                await listener.wait()
