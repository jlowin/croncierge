"""Exercise operator-registered producer types through the MCP tools."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, poll_events_mcp
from pydantic import BaseModel, Field

from croncierge import (
    FEED_EVENT,
    Batch,
    Feed,
    FeedType,
    NamedEvent,
    SQLiteStore,
    create_server,
)


class RepositorySettings(BaseModel):
    repository: str
    every: float = Field(gt=0)


class Release(BaseModel):
    version: str


@dataclass
class Poll:
    repository: str
    every: float
    cursor: str | None
    reply: asyncio.Future[Batch | None]
    stopped: asyncio.Event = field(default_factory=asyncio.Event)

    def release(self, cursor: str, version: str) -> None:
        self.reply.set_result(
            Batch(
                cursor=cursor,
                events={version: NamedEvent("repo.release", Release(version=version))},
            )
        )


@dataclass(frozen=True)
class Repository(Feed):
    repository: str = field(kw_only=True)
    requests: asyncio.Queue[Poll] = field(kw_only=True, repr=False)

    event_models = MappingProxyType({"repo.release": Release})

    async def poll(self, cursor: str | None) -> Batch | None:
        poll = Poll(
            self.repository,
            self.every,
            cursor,
            asyncio.get_running_loop().create_future(),
        )
        self.requests.put_nowait(poll)
        try:
            return await poll.reply
        finally:
            poll.stopped.set()


@pytest.fixture
def requests() -> asyncio.Queue[Poll]:
    return asyncio.Queue()


@pytest.fixture
def factory(requests: asyncio.Queue[Poll]) -> FeedType[RepositorySettings]:
    def build(settings: RepositorySettings) -> Feed:
        if "/" not in settings.repository:
            raise ValueError("Provide an owner/repository name.")
        return Repository(
            "repository",
            every=settings.every,
            repository=settings.repository,
            requests=requests,
        )

    return FeedType("repository", RepositorySettings, build)


@asynccontextmanager
async def connected(
    path: Path, factory: FeedType[RepositorySettings]
) -> AsyncGenerator[tuple[Client, Client]]:
    server = create_server(path, feed_types=[factory], catalog=False, scheduler="local")
    async with (
        asyncio.timeout(5),
        Client(server, extensions=[EventsClientExtension()]) as first,
        Client(server, extensions=[EventsClientExtension()]) as second,
    ):
        yield first, second


def config(name: str, repository: str, every: float) -> dict:
    return {
        "name": name,
        "repository": repository,
        "every": every,
    }


async def test_registered_type_preview_cadences_and_shared_producer(
    tmp_path, factory, requests
):
    path = tmp_path / "broker.db"
    async with connected(path, factory) as (first, second):
        tools = {tool.name: tool for tool in await first.list_tools()}
        assert {"create_catalog_feed", "create_pypi_feed"}.isdisjoint(tools)
        schema = tools["create_repository_feed"].input_schema
        assert set(schema["required"]) == {"name", "repository", "every"}

        settings = config("fast-watch", "org/fast", 0.025)
        preview = await first.call_tool(
            "create_repository_feed", {**settings, "preview": True}
        )
        preview_data = preview.structured_content
        assert preview_data is not None
        assert preview_data["preview"]
        assert (
            preview_data["events"]["repo.release"]["properties"]["version"]["type"]
            == "string"
        )
        assert requests.empty()
        with pytest.raises(ToolError):
            await second.call_tool("get_feed", {"name": "fast-watch"})

        arguments = {"feeds": ["fast-watch"]}
        cursors = [
            (await poll_events_mcp(host, FEED_EVENT, arguments)).cursor
            for host in (first, second)
        ]
        await first.call_tool("create_repository_feed", settings)
        fast = await requests.get()
        assert (fast.repository, fast.every, fast.cursor) == ("org/fast", 0.025, None)

        await first.call_tool(
            "create_repository_feed", config("slow-watch", "org/slow", 60)
        )
        slow = await requests.get()
        assert (slow.repository, slow.every, slow.cursor) == ("org/slow", 60, None)
        fast.release("fast-1", "1.0")
        next_fast = await requests.get()
        assert (next_fast.repository, next_fast.cursor) == ("org/fast", "fast-1")

        result = (
            await second.call_tool("get_feed", {"name": "fast-watch"})
        ).structured_content
        assert result is not None
        assert result["events"]["repo.release"]["required"] == ["version"]
        assert result["subscription"] == {"name": FEED_EVENT, "arguments": arguments}

        received = [
            (await poll_events_mcp(host, FEED_EVENT, arguments, cursor=cursor)).events
            for host, cursor in zip((first, second), cursors, strict=True)
        ]
        [left], [right] = received
        assert left.event_id == right.event_id
        assert (
            left.data
            == right.data
            == {
                "feed": "fast-watch",
                "type": "repo.release",
                "payload": {"version": "1.0"},
            }
        )


async def test_reconfigure_restarts_from_baseline_and_restart_preserves_new_position(
    tmp_path, factory, requests
):
    path = tmp_path / "broker.db"
    async with connected(path, factory) as (host, _):
        await host.call_tool(
            "create_repository_feed", config("watch", "org/original", 0.025)
        )
        first = await requests.get()
        first.release("old-checkpoint", "old-version")
        old = await requests.get()
        assert old.cursor == "old-checkpoint"

        await host.call_tool(
            "update_feed",
            {"name": "watch", "config": {"repository": "org/replacement"}},
        )
        await old.stopped.wait()
        fresh = await requests.get()
        assert (fresh.repository, fresh.every, fresh.cursor) == (
            "org/replacement",
            0.025,
            None,
        )
        fresh.release("fresh-checkpoint", "new-version")
        committed = await requests.get()
        assert committed.cursor == "fresh-checkpoint"

    async with connected(path, factory) as (host, _):
        resumed = await requests.get()
        assert (resumed.repository, resumed.cursor) == (
            "org/replacement",
            "fresh-checkpoint",
        )
        history = (
            await host.call_tool("list_events", {"feed": "watch"})
        ).structured_content
        assert history is not None
        assert [event["data"]["payload"]["version"] for event in history["events"]] == [
            "old-version",
            "new-version",
        ]


async def test_pause_cancels_poll_and_delete_cancels_resumed_producer(
    tmp_path, factory, requests
):
    path = tmp_path / "broker.db"
    async with connected(path, factory) as (host, _):
        await host.call_tool("create_repository_feed", config("watch", "org/repo", 60))
        active = await requests.get()

        paused = (
            await host.call_tool("update_feed", {"name": "watch", "paused": True})
        ).structured_content
        assert paused is not None and paused["status"] == "paused"
        await active.stopped.wait()
        assert active.reply.cancelled()
        assert requests.empty()

        await host.call_tool("update_feed", {"name": "watch", "paused": False})
        resumed = await requests.get()
        assert resumed is not active

        await host.call_tool("delete_feed", {"name": "watch"})
        await resumed.stopped.wait()
        assert resumed.reply.cancelled()
        with pytest.raises(ToolError):
            await host.call_tool("get_feed", {"name": "watch"})
        assert requests.empty()


@pytest.mark.parametrize(
    "settings",
    [
        {"repository": "org/repo", "every": 0},
        {"repository": "missing-owner", "every": 60},
        {"repository": "org/repo", "every": 60, "module": "operator_secret"},
    ],
)
async def test_invalid_custom_config_is_never_persisted(
    tmp_path, factory, requests, settings
):
    path = tmp_path / "broker.db"
    async with connected(path, factory) as (host, _):
        with pytest.raises(ToolError):
            await host.call_tool(
                "create_repository_feed",
                {"name": "invalid", **settings},
            )
        assert not SQLiteStore(path).list_feeds()
        assert requests.empty()


async def test_clients_cannot_load_unregistered_python_types(
    tmp_path, monkeypatch, factory, requests
):
    marker = tmp_path / "imported"
    (tmp_path / "unregistered.py").write_text(
        f"from pathlib import Path\nPath({str(marker)!r}).touch()\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    path = tmp_path / "broker.db"

    async with connected(path, factory) as (host, _):
        assert "create_unregistered_feed" not in {
            tool.name for tool in await host.list_tools()
        }
        with pytest.raises(ToolError):
            await host.call_tool("create_unregistered_feed", {"name": "untrusted"})
        assert not marker.exists()
        assert not SQLiteStore(path).list_feeds()
        assert requests.empty()


async def test_factory_producer_can_read_its_configured_feed_from_poll(tmp_path):
    observed: asyncio.Future[tuple[str, int]] = (
        asyncio.get_running_loop().create_future()
    )

    class InspectingRepository(Feed):
        event_models = MappingProxyType({"repo.release": Release})

        async def poll(self, cursor: str | None) -> Batch | None:
            if not observed.done():
                try:
                    details = await self.get()
                    history = await self.list_events()
                except RuntimeError as error:
                    observed.set_exception(error)
                else:
                    observed.set_result((details.name, len(history.events)))
            return None

    def build(settings: RepositorySettings) -> Feed:
        return InspectingRepository("factory-template", every=settings.every)

    registered = FeedType("repository", RepositorySettings, build)
    async with connected(tmp_path / "broker.db", registered) as (host, _):
        await host.call_tool(
            "create_repository_feed", config("managed-watch", "org/repo", 60)
        )
        assert await observed == ("managed-watch", 0)


async def test_saved_feed_handle_can_be_used_as_attached_aggregate_source(tmp_path):
    path = tmp_path / "broker.db"
    original = create_server(path, catalog=False)
    await original.create_feed("source")
    reopened = create_server(path, catalog=False)

    source = await reopened.get_feed("source")
    aggregate = reopened.add_feed(Feed("collected", sources=[source], inbox=True))
    await source.publish("through saved source")

    [event] = (await aggregate.list_events()).events
    assert event.data.feed == "collected"
    assert event.data.source == "source"
    assert event.data.payload["message"] == "through saved source"
