"""Discover and consume enabled catalog feeds through MCP."""

import asyncio
import sys
from contextlib import aclosing
from datetime import UTC, datetime

import pytest
from fastmcp import Client, FastMCP
from fastmcp_events import (
    EventsClientExtension,
    list_events,
    poll_events_mcp,
    subscribe_events,
)
from mcp.shared.exceptions import MCPError
from mcp_types import INVALID_PARAMS
from support import serve

from croncierge import (
    EVENT,
    FEED_EVENT,
    MESSAGE_EVENT,
    Batch,
    FeedUpdate,
    available_feeds,
    create_server,
    get_feed,
)
from croncierge.cli import main

UV = "github/astral-sh/uv"
STATUS = "status/github"
CATALOG_SAMPLE = {"fastmcp", UV, STATUS, "pypi/pydantic", "earthquakes/4.5"}


@pytest.fixture(autouse=True)
def isolated_cli(monkeypatch):
    monkeypatch.delenv("CRONCIERGE_TOKEN", raising=False)
    monkeypatch.delenv("CRONCIERGE_WEBHOOK_KEY", raising=False)


def test_catalog_lists_available_sources_and_stable_subscription_arguments():
    result = available_feeds()
    assert isinstance(result, tuple)
    catalog = {info.id: info for info in result}
    assert len(catalog) == len(result)
    assert CATALOG_SAMPLE <= catalog.keys()
    for info in result:
        assert info.description.strip()
        assert info.every_seconds > 0
        assert info.kinds
    assert catalog[UV].event == FEED_EVENT
    assert catalog[UV].arguments == {"feed": UV}
    assert "release" in catalog[UV].kinds
    assert catalog["fastmcp"].event == "fastmcp.released"
    assert catalog["fastmcp"].arguments == {"level": "all"}


async def test_default_server_does_not_advertise_catalog_feeds(tmp_path):
    server = create_server(tmp_path / "agenda.db")
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        assert {event.name for event in await list_events(client)} == {
            EVENT,
            MESSAGE_EVENT,
        }
        assert "list_feeds" not in {tool.name for tool in await client.list_tools()}


async def test_legacy_feed_keeps_its_existing_event(tmp_path, monkeypatch):
    source = get_feed("fastmcp")

    async def read(self, cursor):
        return None

    monkeypatch.setattr(type(source), "poll", read)
    server = create_server(tmp_path / "agenda.db", feeds=[source])
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        assert {event.name for event in await list_events(client)} == {
            EVENT,
            MESSAGE_EVENT,
            "fastmcp.released",
        }


async def test_catalog_feed_cannot_emit_for_another_source(monkeypatch):
    source = get_feed(UV)

    async def read(self, cursor):
        update = FeedUpdate(
            feed=STATUS,
            kind="investigating",
            title="Wrong source",
            url="https://example.org/status",
            occurred_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
        return Batch(cursor="next", events={"incident-1": update})

    monkeypatch.setattr(type(source), "poll", read)
    with pytest.raises(ValueError, match="Invalid source"):
        await source.read(None)


async def test_servers_advertise_and_validate_only_their_own_feed_ids(
    tmp_path, monkeypatch
):
    uv = get_feed(UV)
    status = get_feed(STATUS)

    async def read(self, cursor):
        return None

    monkeypatch.setattr(type(uv), "poll", read)
    monkeypatch.setattr(type(status), "poll", read)
    first = create_server(tmp_path / "uv.db", feeds=[uv])
    second = create_server(tmp_path / "status.db", feeds=[status])
    async with (
        asyncio.timeout(10),
        Client(first, extensions=[EventsClientExtension()]) as uv_client,
        Client(second, extensions=[EventsClientExtension()]) as status_client,
    ):
        for client, identifier in ((uv_client, UV), (status_client, STATUS)):
            [event] = [
                item for item in await list_events(client) if item.name == FEED_EVENT
            ]
            assert event.input_schema is not None
            assert event.input_schema["required"] == ["feed"]
            assert event.input_schema["properties"]["feed"]["enum"] == [identifier]
            result = await poll_events_mcp(client, FEED_EVENT, {"feed": identifier})
            assert result.cursor is not None

        for arguments, message in (
            ({"feed": STATUS}, "Unknown or disabled feed"),
            ({"feed": "unknown/feed"}, "Unknown or disabled feed"),
            ({}, "feed"),
        ):
            with pytest.raises(MCPError, match=message) as poll_error:
                await poll_events_mcp(uv_client, FEED_EVENT, arguments)
            assert poll_error.value.error.code == INVALID_PARAMS

            stream = subscribe_events(uv_client, FEED_EVENT, arguments, delivery="push")
            async with aclosing(aiter(stream)) as pushed:
                with pytest.raises(MCPError, match=message) as push_error:
                    await anext(pushed)
            assert push_error.value.error.code == INVALID_PARAMS


async def test_enabled_catalog_sources_share_a_filtered_mcp_event(
    tmp_path, monkeypatch
):
    source = get_feed(UV)
    status = get_feed(STATUS)
    seed: asyncio.Future[Batch] = asyncio.get_running_loop().create_future()

    async def read_uv(self, cursor):
        if self.name == source.name and cursor is None:
            return await seed
        return None

    async def read_fastmcp(self, cursor):
        return None

    fastmcp = get_feed("fastmcp")
    monkeypatch.setattr(type(source), "poll", read_uv)
    monkeypatch.setattr(type(status), "poll", read_uv)
    monkeypatch.setattr(type(fastmcp), "poll", read_fastmcp)
    update = FeedUpdate(
        feed=UV,
        kind="release",
        title="uv 1.2.3",
        url="https://github.com/astral-sh/uv/releases/tag/1.2.3",
        occurred_at=datetime(2026, 1, 1, tzinfo=UTC),
        details={"version": "1.2.3"},
    )
    server = create_server(tmp_path / "agenda.db", feeds=[source, status, fastmcp])
    async with (
        serve(server.http_app()) as (url, _),
        asyncio.timeout(15),
        Client(url + "/mcp", extensions=[EventsClientExtension()]) as client,
    ):
        tools = {tool.name: tool for tool in await client.list_tools()}
        assert tools["list_feeds"].annotations is not None
        assert tools["list_feeds"].annotations.read_only_hint is True
        catalog = await client.call_tool("list_feeds", {})
        assert catalog.structured_content is not None
        receipts = {info["id"]: info for info in catalog.structured_content["result"]}
        assert receipts.keys() == {UV, STATUS, "fastmcp"}
        assert receipts[UV]["event"] == FEED_EVENT
        assert receipts[UV]["arguments"] == {"feed": UV}
        assert receipts[STATUS]["event"] == FEED_EVENT
        assert receipts[STATUS]["arguments"] == {"feed": STATUS}
        assert receipts["fastmcp"]["event"] == "fastmcp.released"
        assert receipts["fastmcp"]["arguments"] == {"level": "all"}

        events = {event.name: event for event in await list_events(client)}
        assert set(events) == {EVENT, MESSAGE_EVENT, FEED_EVENT, "fastmcp.released"}
        schema = events[FEED_EVENT].input_schema
        assert schema is not None
        assert schema["required"] == ["feed"]
        assert set(schema["properties"]) == {"feed", "kind"}

        filters = (
            {"feed": UV, "kind": "release"},
            {"feed": UV},
            {"feed": UV, "kind": "investigating"},
            {"feed": STATUS},
        )
        cursors = [
            (await poll_events_mcp(client, FEED_EVENT, args)).cursor for args in filters
        ]
        message_args = {"topic": FEED_EVENT}
        message_cursor = (
            await poll_events_mcp(client, MESSAGE_EVENT, message_args)
        ).cursor
        fake = await client.call_tool(
            "publish",
            {
                **message_args,
                "message": "Impersonation attempt",
                "context": update.model_dump(mode="json"),
            },
        )
        assert fake.structured_content is not None
        [message] = (
            await poll_events_mcp(
                client, MESSAGE_EVENT, message_args, cursor=message_cursor
            )
        ).events
        assert message.event_id == fake.structured_content["event_id"]
        assert not (
            await poll_events_mcp(client, FEED_EVENT, filters[0], cursor=cursors[0])
        ).events

        stream = subscribe_events(
            client, FEED_EVENT, filters[0], cursor=cursors[0], delivery="push"
        )
        async with aclosing(aiter(stream)) as pushed:
            seed.set_result(Batch(cursor="next", events={"release-123": update}))
            event = await anext(pushed)
        assert event.name == FEED_EVENT
        assert event.event_id == f"{UV}:release-123"
        assert FeedUpdate.model_validate(event.data) == update
        for args, cursor, expected in zip(
            filters, cursors, ([event.event_id], [event.event_id], [], []), strict=True
        ):
            results = await poll_events_mcp(client, FEED_EVENT, args, cursor=cursor)
            assert [record.event_id for record in results.events] == expected


def test_cli_catalog_lists_sources_without_starting_the_server(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["croncierge", "feeds"])

    def unexpected_server(*args, **kwargs):
        pytest.fail("Catalog listing must not construct a server or open an agenda")

    monkeypatch.setattr("croncierge.cli.create_server", unexpected_server)
    main()
    output = capsys.readouterr().out
    assert all(item in output for item in CATALOG_SAMPLE)
    assert "Stable FastMCP releases on PyPI" in output
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    ("second", "reason"), [(UV, "only once"), ("unknown/feed", "Unknown feed")]
)
def test_cli_rejects_duplicate_and_unknown_feeds_before_starting(
    tmp_path, monkeypatch, capsys, second, reason
):
    db = tmp_path / "agenda.db"
    monkeypatch.setattr(
        sys, "argv", ["croncierge", "--db", str(db), "--feed", UV, "--feed", second]
    )

    def unexpected_server(*args, **kwargs):
        pytest.fail("Invalid feed IDs must be rejected before constructing a server")

    monkeypatch.setattr("croncierge.cli.create_server", unexpected_server)
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    assert reason in capsys.readouterr().err
    assert not db.exists()


def test_cli_accepts_repeated_feeds(tmp_path, monkeypatch):
    db = tmp_path / "agenda.db"
    launched = []

    def capture(database, *, auth, webhooks, feeds):
        launched.append((database, [source.name for source in feeds]))
        return FastMCP("test")

    monkeypatch.setattr(
        sys, "argv", ["croncierge", "--db", str(db), "--feed", UV, "--feed", STATUS]
    )
    monkeypatch.setattr("croncierge.cli.create_server", capture)
    monkeypatch.setattr(FastMCP, "run", lambda server, **kwargs: None)
    main()
    assert launched == [(str(db), [get_feed(UV).name, get_feed(STATUS).name])]
