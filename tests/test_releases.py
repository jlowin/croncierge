"""FastMCP releases from a synthetic PyPI index through the OSS MCP interface."""

import asyncio
import sys
from collections import deque
from contextlib import aclosing
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import httpx2
import pytest
from cryptography.fernet import Fernet
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp_events import (
    EventsClientExtension,
    list_events,
    new_webhook_secret,
    poll_events_mcp,
    subscribe_events,
    subscribe_webhook,
    verify_webhook,
)
from mcp.shared.exceptions import MCPError
from mcp_types import INVALID_PARAMS
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from support import serve

from croncierge import (
    FEED_EVENT,
    AllowedWebhooks,
    Batch,
    FeedUpdate,
    create_server,
    feed,
    releases,
)
from croncierge.cli import main
from croncierge.releases import fastmcp_releases, poll_releases
from croncierge.webhooks import encrypted_store

SIMPLE = "https://pypi.org/simple/fastmcp/"
MEDIA = "application/vnd.pypi.simple.v1+json"


def file(version, uploaded, *, yanked=False, suffix=".tar.gz", project="fastmcp"):
    return {
        "filename": f"{project}-{version}{suffix}",
        "upload-time": uploaded.isoformat().replace("+00:00", "Z"),
        "yanked": yanked,
    }


def index_response(serial, files):
    return httpx2.Response(
        200,
        json={
            "name": "fastmcp",
            "meta": {"_last-serial": serial, "api-version": "1.4"},
            "files": files,
        },
        headers={"Content-Type": MEDIA, "ETag": f'"{serial}"'},
    )


def index_client(respond):
    def checked(request):
        assert request.method == "GET"
        assert str(request.url) == SIMPLE
        assert request.headers["Accept"] == MEDIA
        return respond(request.headers.get("If-None-Match"))

    return httpx2.AsyncClient(transport=httpx2.MockTransport(checked))


async def test_pypi_baselines_then_selects_only_stable_available_versions():
    now = datetime.now(UTC)
    old = file("4.2.10", now - timedelta(days=1))
    maintenance = file("3.4.16", now - timedelta(days=1))
    patch = file("4.2.11", now)
    wheel = file("4.2.11", now, suffix="-py3-none-any.whl")
    older_branch_patch = file("3.4.17", now, suffix="-py3-none-any.whl")
    responses = deque(
        [
            (None, index_response(10, [old, maintenance])),
            (
                '"10"',
                index_response(
                    11,
                    [
                        old,
                        maintenance,
                        patch,
                        wheel,
                        older_branch_patch,
                        file("4.3.0a1", now),
                        file("5.0.0", now, yanked="broken"),
                        file("4.2.12", now, suffix=".zip"),
                        file("4.2.13", now, project="other"),
                    ],
                ),
            ),
            ('"11"', index_response(9, [file("9.9.9", now)])),
            ('"11"', index_response(12, [maintenance, old, older_branch_patch])),
            (
                '"12"',
                index_response(
                    13, [wheel, older_branch_patch, patch, old, maintenance]
                ),
            ),
        ]
    )

    def respond(etag):
        expected, response = responses.popleft()
        assert etag == expected
        return response

    async with index_client(respond) as client:
        baseline = await poll_releases(None, client)
        assert baseline is not None
        assert baseline.events == {}
        batch = await poll_releases(baseline.cursor, client)
        assert batch is not None
        assert set(batch.events) == {"4.2.11", "3.4.17"}
        assert await poll_releases(batch.cursor, client) is None
        absent = await poll_releases(batch.cursor, client)
        assert absent is not None and absent.events == {}
        readded = await poll_releases(absent.cursor, client)
        assert readded is not None and readded.events == {}


async def test_pypi_unchanged_stale_and_failed_snapshots_do_not_advance():
    now = datetime.now(UTC)
    old = file("4.2.10", now - timedelta(days=1))
    responses = deque(
        [
            index_response(10, [old]),
            httpx2.Response(304),
            index_response(9, [file("9.9.9", now)]),
            index_response(10, [file("9.9.9", now)]),
            httpx2.Response(503),
            httpx2.Response(200, json={"name": "fastmcp", "files": []}),
            index_response(99, [file("4.3.0a1", now)]),
            index_response(11, [old, file("4.2.11", now)]),
        ]
    )

    def respond(etag):
        assert etag == (None if len(responses) == 8 else '"10"')
        return responses.popleft()

    async with index_client(respond) as client:
        baseline = await poll_releases(None, client)
        assert baseline is not None
        assert await poll_releases(baseline.cursor, client) is None
        assert await poll_releases(baseline.cursor, client) is None
        assert await poll_releases(baseline.cursor, client) is None
        with pytest.raises(httpx2.HTTPStatusError):
            await poll_releases(baseline.cursor, client)
        with pytest.raises(ValueError):
            await poll_releases(baseline.cursor, client)
        with pytest.raises(ValueError, match="no usable releases"):
            await poll_releases(baseline.cursor, client)
        recovered = await poll_releases(baseline.cursor, client)
        assert recovered is not None
        assert set(recovered.events) == {"4.2.11"}


@pytest.fixture
def live_index(monkeypatch):
    now = datetime.now(UTC).replace(microsecond=0)
    old = [file("4.2.10", now - timedelta(days=1))]
    ready = asyncio.Event()
    settled = asyncio.Event()
    current = old

    def respond(etag):
        if etag == '"10"':
            ready.set()
        elif etag == '"11"':
            settled.set()
        serial = 10 if current is old else 11
        if etag == f'"{serial}"':
            return httpx2.Response(304)
        return index_response(serial, current)

    monkeypatch.setattr(releases, "_client", lambda: index_client(respond))

    def publish(*versions):
        nonlocal current
        current = [*old, *(file(version, now) for version in versions)]

    return replace(fastmcp_releases, every=0.05), ready, settled, publish, now


def events_client(target, **options):
    return Client(target, extensions=[EventsClientExtension()], **options)


async def test_release_feed_is_opt_in(tmp_path):
    async with events_client(create_server(tmp_path / "agenda.db")) as client:
        assert [event.name for event in await list_events(client)] == [FEED_EVENT]
        with pytest.raises(ToolError):
            await client.call_tool("get_feed", {"name": "fastmcp"})


async def test_release_push_matches_wire_poll_and_typed_discovery(tmp_path, live_index):
    feed, ready, settled, publish, uploaded = live_index
    database = tmp_path / "agenda.db"
    server = create_server(database, feeds=[feed], scheduler="local")
    filters = {"feeds": ["fastmcp"], "types": ["pypi.release"]}
    async with events_client(server) as client, asyncio.timeout(10):
        await ready.wait()
        assert [event.name for event in await list_events(client)] == [FEED_EVENT]
        result = await client.call_tool("get_feed", {"name": "fastmcp"})
        details = result.structured_content
        assert details is not None
        schema = details["events"]["pypi.release"]
        assert set(schema["properties"]["kind"]["enum"]) == {"major", "minor", "patch"}
        assert schema["properties"]["version"]["type"] == "string"

        subscription = subscribe_events(
            client,
            FEED_EVENT,
            {**filters, "kinds": ["minor", "major"]},
            delivery="push",
        )
        async with (
            aclosing(aiter(subscription)) as stream,
            asyncio.TaskGroup() as tasks,
        ):
            incoming = tasks.create_task(anext(stream))
            while subscription.cursor is None:
                assert not incoming.done()
                await asyncio.sleep(0.01)
            cursor = subscription.cursor
            publish("4.2.11", "4.3.0", "5.0.0")
            pushed = await incoming
        await settled.wait()

        kinds = {"4.2.11": "patch", "4.3.0": "minor", "5.0.0": "major"}
        ids = {}
        for selection, expected in (
            (None, set(kinds)),
            (["minor", "major"], {"4.3.0", "5.0.0"}),
            (["major"], {"5.0.0"}),
        ):
            args = filters if selection is None else {**filters, "kinds": selection}
            result = await poll_events_mcp(client, FEED_EVENT, args, cursor=cursor)
            by_version = {
                event.data["payload"]["version"]: event for event in result.events
            }
            assert len(result.events) == len(expected)
            assert set(by_version) == expected
            if selection == ["minor", "major"]:
                assert pushed in result.events
            for version, event in by_version.items():
                assert event.name == FEED_EVENT
                assert event.data["feed"] == "fastmcp"
                assert event.data["type"] == "pypi.release"
                assert event.event_id == ids.setdefault(version, event.event_id)
                payload = event.data["payload"]
                assert payload["project"] == "fastmcp"
                assert payload["kind"] == kinds[version]
                assert payload["url"] == f"https://pypi.org/project/fastmcp/{version}/"
                assert datetime.fromisoformat(payload["published_at"]) == uploaded
        assert len(set(ids.values())) == len(kinds)

    restarted = create_server(database, feeds=[feed], scheduler="local")
    async with events_client(restarted) as client:
        replay = await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
    assert {e.data["payload"]["version"]: e.event_id for e in replay.events} == ids


async def test_publishing_to_release_feed_does_not_forge_release(tmp_path, live_index):
    feed, ready, _, _, _ = live_index
    server = create_server(tmp_path / "agenda.db", feeds=[feed], scheduler="local")
    async with events_client(server) as client, asyncio.timeout(10):
        await ready.wait()
        filters = {"types": ["pypi.release"]}
        cursor = (await poll_events_mcp(client, FEED_EVENT, filters)).cursor
        message = {"message": "FastMCP 99.0.0", "context": {"version": "99.0.0"}}
        with pytest.raises(ToolError):
            await client.call_tool("publish", {"feed": "fastmcp", **message})
        await client.call_tool("create_topic", {"name": "pypi.release"})
        await client.call_tool("publish", {"feed": "pypi.release", **message})
        assert not (
            await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
        ).events


@pytest.mark.parametrize("feed_name", ["fastmcp", "status/github"])
async def test_feed_reaches_persisted_signed_webhook_after_restart(
    tmp_path, live_index, feed_name
):
    source, ready, _, publish, _ = live_index
    arguments = {"feeds": [feed_name]}
    expected_type = "pypi.release"
    expected_fields = {"version": "4.2.11", "project": "fastmcp"}
    if feed_name == "status/github":
        arguments["kinds"] = ["resolved"]
        expected_type = "status/github"
        expected_fields = {"feed": "status/github", "kind": "resolved"}
        ready = asyncio.Event()
        updated = asyncio.Event()

        @feed("status/github", every=0.05, model=FeedUpdate)
        async def status(cursor):
            if cursor is None:
                return Batch("baseline")
            ready.set()
            if cursor != "baseline" or not updated.is_set():
                return None

            def update(kind):
                return FeedUpdate(
                    feed="status/github",
                    kind=kind,
                    title="API Incident",
                    url="https://www.githubstatus.com/incidents/incident",
                    occurred_at=datetime(2026, 12, 20, tzinfo=UTC),
                )

            return Batch(
                "next",
                {
                    "incident:open": update("investigating"),
                    "incident:close": update("resolved"),
                },
            )

        source = status

    secret = new_webhook_secret()
    key = Fernet.generate_key().decode()
    incoming = asyncio.Queue()

    async def receive(request):
        event = verify_webhook(secret, request.headers, await request.body())
        if event.get("type") == "verification":
            return JSONResponse({"challenge": event["challenge"]})
        if event.get("type") == "gap":
            return Response(status_code=204)
        incoming.put_nowait((request.headers["X-MCP-Subscription-Id"], event))
        return Response(status_code=204)

    receiver = Starlette(routes=[Route("/release", receive, methods=["POST"])])
    async with serve(receiver, tmp_path) as (origin, tls), asyncio.timeout(15):

        def app():
            auth = StaticTokenVerifier(
                tokens={"test": {"client_id": "host", "sub": "owner"}}
            )
            hooks = AllowedWebhooks(
                [origin],
                allow_private_addresses=True,
                ssl_context=tls,
                store=encrypted_store(tmp_path / "leases", key),
                interval=0.1,
                # A canceled sender's claim lasts three POST timeouts plus
                # the interval. Give the loopback restart time to take over.
                timeout=1.0,
            )
            return create_server(
                tmp_path / "agenda.db",
                auth=auth,
                webhooks=hooks,
                feeds=[source],
                scheduler="local",
            ).http_app()

        async with (
            serve(app()) as (base, _),
            events_client(base + "/mcp", auth="test") as host,
        ):
            await ready.wait()
            target = origin + "/release"
            with pytest.raises(MCPError) as error:
                await subscribe_webhook(
                    host, FEED_EVENT, {}, url=target, secret=secret, ttl_ms=300_000
                )
            assert error.value.error.code == INVALID_PARAMS
            lease = await subscribe_webhook(
                host, FEED_EVENT, arguments, url=target, secret=secret, ttl_ms=300_000
            )

        if feed_name == "status/github":
            updated.set()
        else:
            publish("4.2.11")
        async with serve(app()):
            subscription_id, event = await incoming.get()
        assert subscription_id == lease.id
        assert event["name"] == FEED_EVENT
        assert event["eventId"]
        assert event["data"]["feed"] == feed_name
        assert event["data"]["type"] == expected_type
        payload = event["data"]["payload"]
        assert {key: payload[key] for key in expected_fields} == expected_fields
        assert incoming.empty()


@pytest.mark.parametrize(
    "arguments", [{"kinds": "patch"}, {"all": True, "feeds": ["fastmcp"]}]
)
async def test_release_poll_rejects_invalid_filter(tmp_path, live_index, arguments):
    feed, _, _, _, _ = live_index
    async with events_client(
        create_server(tmp_path / "agenda.db", feeds=[feed], scheduler="local")
    ) as client:
        with pytest.raises(MCPError):
            await poll_events_mcp(client, FEED_EVENT, arguments)


async def test_cli_enables_fastmcp_feed(tmp_path, monkeypatch, live_index):
    monkeypatch.delenv("CRONCIERGE_TOKEN", raising=False)
    monkeypatch.delenv("CRONCIERGE_WEBHOOK_KEY", raising=False)
    monkeypatch.setattr(
        sys,
        "argv",
        ["croncierge", "--db", str(tmp_path / "agenda.db"), "--feed", "fastmcp"],
    )
    launched = []
    monkeypatch.setattr(
        FastMCP, "run", lambda server, **options: launched.append(server)
    )
    main()

    [server] = launched
    async with (
        serve(server.http_app()) as (base, _),
        events_client(base + "/mcp") as client,
    ):
        assert [event.name for event in await list_events(client)] == [FEED_EVENT]
        result = await client.call_tool("get_feed", {"name": "fastmcp"})
        assert result.structured_content is not None
        assert set(result.structured_content["events"]) == {"pypi.release"}


def test_cli_rejects_unknown_feed(tmp_path, monkeypatch, capsys):
    database = tmp_path / "agenda.db"
    monkeypatch.setattr(
        sys, "argv", ["croncierge", "--db", str(database), "--feed", "unknown"]
    )
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    assert "invalid choice" in capsys.readouterr().err
    assert not database.exists()
