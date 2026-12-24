"""Run the Dagster report against a controlled index and a loopback MCP broker."""

import asyncio
from contextlib import aclosing
from importlib import import_module
from importlib.metadata import version
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

import httpx2
import pytest
from fastmcp import Client
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events

from croncierge import create_server, releases

dg = pytest.importorskip("dagster")
adapter = import_module("croncierge.dagster")
dagster_feed = import_module("dagster_feed")
REPORT_TOPIC = {"topic": "fastmcp-report"}
RELEASE_TOPIC = {"topic": "fastmcp-releases"}
LATEST = "4.10.0"
RELEASE_URL = f"https://pypi.org/project/fastmcp/{LATEST}/"


def index_response(serial, files):
    return httpx2.Response(
        200,
        headers={"ETag": f'"serial-{serial}"'},
        json={
            "name": "fastmcp",
            "meta": {"_last-serial": serial},
            "files": [
                {
                    "filename": f"fastmcp-{version}.tar.gz",
                    "upload-time": f"2026-12-{day:02d}T12:00:00Z",
                    "yanked": yanked,
                }
                for version, day, yanked in files
            ],
        },
    )


@pytest.fixture
async def broker(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "tests"))
    serve = import_module("support").serve
    producer_token = uuid4().hex
    subscriber_token = uuid4().hex
    auth = StaticTokenVerifier(
        tokens={
            producer_token: {"client_id": "dagster", "sub": "operator"},
            subscriber_token: {"client_id": "subscriber", "sub": "operator"},
        }
    )
    app = create_server(tmp_path / "agenda.db", auth=auth).http_app()
    async with serve(app) as (base, _):
        url = base + "/mcp"
        monkeypatch.setenv("CRONCIERGE_FEED_URL", url)
        monkeypatch.setenv("CRONCIERGE_FEED_TOKEN", producer_token)
        async with Client(
            url, auth=subscriber_token, extensions=[EventsClientExtension()]
        ) as client:
            yield client


def bind_index(monkeypatch, handler):
    monkeypatch.setattr(
        releases,
        "_client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(handler)),
    )


def evaluate_watch(cursor=None):
    with dg.build_sensor_context(cursor=cursor) as context:
        return dagster_feed.check_pypi.evaluate_tick(context)


def materialize_report():
    job = dagster_feed.defs.resolve_implicit_global_asset_job_def()
    return job.execute_in_process(raise_on_error=False)


async def test_report_materializes_and_publishes_without_consuming_watcher_cursor(
    broker, monkeypatch
):
    requests = []

    def pypi(request):
        assert str(request.url) == releases.INDEX
        requests.append(request.headers.get("If-None-Match"))
        early = [("4.9.0", 19, False)]
        if len(requests) == 1:
            return index_response(1, early)
        return index_response(
            2,
            [
                *early,
                (LATEST, 20, False),
                ("4.9.1", 22, False),
                ("5.0.0rc1", 23, False),
                ("6.0.0", 24, "withdrawn"),
            ],
        )

    bind_index(monkeypatch, pypi)
    seed = await asyncio.to_thread(evaluate_watch)
    assert seed.cursor and not seed.run_requests
    assert seed.skip_message == (
        "Saved the initial baseline for fastmcp.released. Watching for new items."
    )

    release_checkpoint = await poll_events_mcp(
        broker, "message.published", RELEASE_TOPIC
    )
    messages = subscribe_events(
        broker, "message.published", REPORT_TOPIC, delivery="push"
    )
    async with (
        asyncio.timeout(12),
        aclosing(aiter(messages)) as stream,
        asyncio.TaskGroup() as tasks,
    ):
        received = tasks.create_task(anext(stream))
        while messages.cursor is None:
            await asyncio.sleep(0.01)
        result = await asyncio.to_thread(materialize_report)
        assert result.success
        event = await received

    [materialization] = result.get_asset_materialization_events()
    asset = materialization.step_materialization_data.materialization
    assert asset.asset_key == dg.AssetKey("fastmcp_release_report")
    metadata = asset.metadata
    assert metadata["installed"] == dg.MetadataValue.text(version("fastmcp"))
    assert metadata["latest"] == dg.MetadataValue.text(LATEST)
    assert metadata["release"] == dg.MetadataValue.url(RELEASE_URL)
    assert metadata["event_id"] == dg.MetadataValue.text(event.event_id)
    assert event.data["topic"] == REPORT_TOPIC["topic"]
    assert event.data["context"] == {
        "installed": metadata["installed"].value,
        "latest": LATEST,
        "url": RELEASE_URL,
        "run_id": result.run_id,
    }

    assert not (
        await poll_events_mcp(
            broker, "message.published", RELEASE_TOPIC, cursor=release_checkpoint.cursor
        )
    ).events

    watched = await asyncio.to_thread(evaluate_watch, seed.cursor)
    assert watched.cursor and watched.cursor != seed.cursor
    assert {item.run_key for item in watched.run_requests or ()} == {
        f"{releases.RELEASE_EVENT}:{LATEST}",
        f"{releases.RELEASE_EVENT}:4.9.1",
    }
    assert requests == [None, None, '"serial-1"']


async def test_index_failure_materializes_nothing_and_publishes_nothing(
    broker, monkeypatch
):
    def pypi(request):
        assert str(request.url) == releases.INDEX
        return httpx2.Response(503)

    bind_index(monkeypatch, pypi)
    report = await poll_events_mcp(broker, "message.published", REPORT_TOPIC)
    releases_feed = await poll_events_mcp(broker, "message.published", RELEASE_TOPIC)
    result = await asyncio.to_thread(materialize_report)
    assert not result.success and not result.get_asset_materialization_events()
    for topic, checkpoint in (
        (REPORT_TOPIC, report.cursor),
        (RELEASE_TOPIC, releases_feed.cursor),
    ):
        assert not (
            await poll_events_mcp(broker, "message.published", topic, cursor=checkpoint)
        ).events


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1.badhost:8765/mcp",
        "http://user@127.0.0.1:8765/mcp",
        "http://192.168.1.1:8765/mcp",
        "http://127.0.0.1:8765/other",
        "http://127.0.0.1:8765/mcp?extra=1",
        "http://127.0.0.1/mcp",
    ],
)
def test_rejects_cleartext_urls_outside_local_exception(monkeypatch, url):
    monkeypatch.setenv("CRONCIERGE_FEED_URL", url)
    monkeypatch.setenv("CRONCIERGE_FEED_TOKEN", uuid4().hex)
    client = MagicMock()
    monkeypatch.setattr(adapter, "Client", client)
    with pytest.raises(ValueError):
        adapter.publisher()
    client.assert_not_called()
