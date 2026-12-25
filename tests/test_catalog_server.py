"""Discover and consume enabled catalog feeds through MCP."""

import asyncio
import sys
from contextlib import aclosing
from datetime import UTC, datetime

import pytest
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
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
    FEED_EVENT,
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
        assert get_feed(info.id).name == info.id
        assert info.description.strip()
        assert info.every_seconds > 0
        assert info.kinds
    assert catalog[UV].event == FEED_EVENT
    assert catalog[UV].arguments == {"feeds": [UV]}
    assert "release" in catalog[UV].kinds
    assert catalog["fastmcp"].event == FEED_EVENT
    assert catalog["fastmcp"].arguments == {"feeds": ["fastmcp"]}


async def test_default_server_advertises_broker_without_installed_catalog_feeds(
    tmp_path,
):
    server = create_server(tmp_path / "agenda.db")
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        assert [event.name for event in await list_events(client)] == [FEED_EVENT]
        feeds = await client.call_tool("list_feeds", {})
        assert feeds.structured_content == {"result": []}
        types = await client.call_tool("list_feed_types", {})
        assert types.structured_content is not None
        available = {item["type"]: item for item in types.structured_content["result"]}
        assert {"topic", "clock", "aggregate", "catalog"} <= available.keys()
        assert available["topic"]["publishable"]
        assert not available["catalog"]["publishable"]
        assert available["catalog"]["description"]
        assert "source" in available["catalog"]["config_schema"]["properties"]


async def test_catalog_tool_searches_source_and_description_offline(
    tmp_path, monkeypatch
):
    def unexpected_read(*args, **kwargs):
        pytest.fail("Catalog discovery must not contact upstream")

    monkeypatch.setattr("croncierge.catalog._client", unexpected_read)
    monkeypatch.setattr("croncierge.releases._client", unexpected_read)
    async with Client(create_server(tmp_path / "agenda.db")) as client:
        result = await client.call_tool("list_catalog", {})
        rows = {row["source"]: row for row in result.structured_content["result"]}
        assert CATALOG_SAMPLE <= rows.keys()
        assert all(row["feed"] is row["status"] is None for row in rows.values())
        assert rows["fastmcp"] == {
            "source": "fastmcp",
            "description": "Stable FastMCP releases on PyPI",
            "every_seconds": get_feed("fastmcp").every,
            "kinds": ["major", "minor", "patch"],
            "feed": None,
            "status": None,
        }
        for query in ("FASTMCP", "sTaBlE FaStMcP ReLeAsEs"):
            result = await client.call_tool("list_catalog", {"query": query})
            assert result.structured_content["result"] == [rows["fastmcp"]]
        result = await client.call_tool(
            "list_catalog", {"query": "no-source-by-this-name"}
        )
        assert result.structured_content["result"] == []
        with pytest.raises(ToolError, match="list_catalog"):
            await client.call_tool(
                "create_feed",
                {"name": "missing", "type": "catalog", "config": {"source": "nope"}},
            )


async def test_disable_catalog_hides_catalog_tool(tmp_path):
    async with Client(create_server(tmp_path / "agenda.db", catalog=False)) as client:
        assert "list_catalog" not in {tool.name for tool in await client.list_tools()}


async def test_installed_fastmcp_feed_exposes_typed_schema(tmp_path, monkeypatch):
    source = get_feed("fastmcp")

    async def read(self, cursor):
        return None

    monkeypatch.setattr(type(source), "poll", read)
    server = create_server(tmp_path / "agenda.db", feeds=[source])
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        [event] = await list_events(client)
        assert event.name == FEED_EVENT
        result = await client.call_tool("get_feed", {"name": "fastmcp"})
        details = result.structured_content
        assert details is not None
        assert details["type"] == "installed"
        assert details["subscription"] == {
            "name": FEED_EVENT,
            "arguments": {"feeds": ["fastmcp"]},
        }
        assert (
            details["events"]["pypi.release"]["properties"]["version"]["type"]
            == "string"
        )


async def test_dynamic_catalog_feed_can_be_paused_and_resumed(tmp_path, monkeypatch):
    async def read(self, cursor):
        return None

    monkeypatch.setattr(type(get_feed("fastmcp")), "poll", read)
    async with Client(create_server(tmp_path / "agenda.db")) as client:
        await client.call_tool(
            "create_feed",
            {
                "name": "release-watch",
                "type": "catalog",
                "config": {"source": "fastmcp"},
            },
        )
        for paused, expected in [(True, "paused"), (False, "active")]:
            await client.call_tool(
                "update_feed", {"name": "release-watch", "paused": paused}
            )
            result = await client.call_tool("get_feed", {"name": "release-watch"})
            details = result.structured_content
            assert details is not None
            assert details["status"] == expected
            assert details["config"] == {"source": "fastmcp"}
            assert set(details["events"]) == {"pypi.release"}
            for query in ("faStMcP", "RELEASE-WATCH"):
                rows = await client.call_tool("list_catalog", {"query": query})
                [row] = rows.structured_content["result"]
                assert row["source"] == "fastmcp"
                assert row["feed"] == "release-watch"
                assert row["status"] == expected
        with pytest.raises(ToolError, match="release-watch"):
            await client.call_tool(
                "create_feed",
                {
                    "name": "duplicate",
                    "type": "catalog",
                    "config": {"source": "fastmcp"},
                },
            )
        with pytest.raises(ToolError, match="release-watch"):
            await client.call_tool("get_feed", {"name": "fastmcp"})
        with pytest.raises(ToolError):
            await client.call_tool(
                "publish", {"feed": "release-watch", "message": "fake release"}
            )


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


async def test_subscription_can_target_a_feed_not_yet_installed(tmp_path):
    server = create_server(tmp_path / "agenda.db")
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        for identifier in (UV, STATUS, "future/topic"):
            result = await poll_events_mcp(client, FEED_EVENT, {"feeds": [identifier]})
            assert result.cursor is not None
            assert not result.events
        with pytest.raises(MCPError) as error:
            await poll_events_mcp(client, FEED_EVENT, {})
        assert error.value.error.code == INVALID_PARAMS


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
        receipts = {info["name"]: info for info in catalog.structured_content["result"]}
        assert receipts.keys() == {UV, STATUS, "fastmcp"}
        assert all(info["type"] == "installed" for info in receipts.values())

        [event_type] = await list_events(client)
        assert event_type.name == FEED_EVENT
        assert set(event_type.input_schema["properties"]) == {
            "feeds",
            "types",
            "kinds",
            "all",
        }

        filters = (
            {"feeds": [UV], "types": ["github.release"], "kinds": ["release"]},
            {"feeds": [UV]},
            {"feeds": [UV], "kinds": ["investigating"]},
            {"feeds": [STATUS]},
        )
        cursors = [
            (await poll_events_mcp(client, FEED_EVENT, args)).cursor for args in filters
        ]
        with pytest.raises(ToolError):
            await client.call_tool(
                "publish",
                {
                    "feed": UV,
                    "message": "Impersonation attempt",
                    "context": update.model_dump(mode="json"),
                },
            )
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
        assert event.event_id
        assert event.data["feed"] == UV
        assert event.data["type"] == "github.release"
        assert FeedUpdate.model_validate(event.data["payload"]) == update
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

    monkeypatch.setattr("croncierge.cli.Croncierge", unexpected_server)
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

    monkeypatch.setattr("croncierge.cli.Croncierge", unexpected_server)
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    assert reason in capsys.readouterr().err
    assert not db.exists()


def test_cli_accepts_repeated_feeds(tmp_path, monkeypatch):
    db = tmp_path / "agenda.db"
    launched = []

    def capture(database, *, auth, webhooks, feeds, feed_types, catalog, scheduler):
        assert not feed_types
        assert scheduler == "local"
        launched.append((database, [source.name for source in feeds], catalog))
        return FastMCP("test")

    monkeypatch.setattr(
        sys, "argv", ["croncierge", "--db", str(db), "--feed", UV, "--feed", STATUS]
    )
    monkeypatch.setattr("croncierge.cli.Croncierge", capture)
    monkeypatch.setattr(FastMCP, "run", lambda server, **kwargs: None)
    main()
    assert launched == [(str(db), [get_feed(UV).name, get_feed(STATUS).name], True)]
