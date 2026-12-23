"""Exercise the optional Dagster example without calling PyPI."""

import asyncio
from contextlib import aclosing
from importlib import import_module
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import httpx2
import pytest
from fastmcp import Client
from fastmcp_events import EventsClientExtension, subscribe_events

from croncierge import create_server, releases

dg = pytest.importorskip("dagster")
dagster_feed = import_module("dagster_feed")


@pytest.mark.parametrize(
    ("url", "token", "error"),
    [
        (None, "fake-token", "Set both"),
        ("https://broker.example/mcp", None, "Set both"),
        ("https://broker.example/mcp", " ", "Set both"),
        ("http://broker.example/mcp", "fake-token", "Use an HTTPS"),
        ("https://user:secret@broker.example/mcp", "fake-token", "Use an HTTPS"),
        ("https://broker.example/mcp?secret=inline", "fake-token", "Use an HTTPS"),
    ],
)
def test_remote_publisher_rejects_invalid_settings(monkeypatch, url, token, error):
    for key, value in (
        ("CRONCIERGE_FEED_URL", url),
        ("CRONCIERGE_FEED_TOKEN", token),
    ):
        if value is None:
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, value)
    client = MagicMock()
    monkeypatch.setattr(dagster_feed, "Client", client)
    with pytest.raises(ValueError, match=error):
        dagster_feed.publisher()
    client.assert_not_called()


def test_remote_job_forwards_auth_and_records_publication_metadata(monkeypatch):
    endpoint = "https://broker.example/mcp"
    token = "fake-operator-token"
    version = "4.3.0"
    url = f"https://pypi.org/project/fastmcp/{version}/"
    event_id = "local-test-event"
    monkeypatch.setenv("CRONCIERGE_FEED_URL", endpoint)
    monkeypatch.setenv("CRONCIERGE_FEED_TOKEN", token)
    client = MagicMock()
    publish = AsyncMock()
    publish.return_value.structured_content = {
        "topic": dagster_feed.TOPIC,
        "event_id": event_id,
    }
    client.return_value.__aenter__.return_value.call_tool = publish
    monkeypatch.setattr(dagster_feed, "Client", client)

    result = dagster_feed.announce_release.execute_in_process(
        run_config=dg.RunConfig(
            ops={"publish_release": dagster_feed.Notice(version=version, url=url)}
        )
    )
    assert result.success and result.output_for_node("publish_release") == event_id
    client.assert_called_once_with(endpoint, auth=token)
    publish.assert_awaited_once_with(
        "publish",
        {
            "topic": dagster_feed.TOPIC,
            "message": f"FastMCP {version} is available on PyPI.",
            "context": {"version": version, "url": url},
        },
    )
    [output] = [
        event
        for event in result.events_for_node("publish_release")
        if event.event_type == dg.DagsterEventType.STEP_OUTPUT
    ]
    assert {
        key: value.value for key, value in output.event_specific_data.metadata.items()
    } == {
        "event_id": event_id,
        "version": version,
    }


async def test_dagster_sensor_publishes_new_release(tmp_path, monkeypatch):
    # Reuse the loopback fixture without requiring PYTHONPATH for this example.
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "tests"))
    serve = import_module("support").serve
    version = "4.3.0"
    responses = iter(
        (
            (200, "initial", ["4.2.11"]),
            (200, "updated", ["4.2.11", version]),
            (304, "updated", []),
        )
    )

    def pypi(request):
        status, etag, versions = next(responses)
        assert str(request.url) == releases.INDEX
        if not versions:
            assert request.headers["If-None-Match"] == '"updated"'
            return httpx2.Response(status)
        if etag == "updated":
            assert request.headers["If-None-Match"] == '"initial"'
        return httpx2.Response(
            status,
            headers={"ETag": f'"{etag}"'},
            json={
                "name": "fastmcp",
                "meta": {"_last-serial": len(versions)},
                "files": [
                    {
                        "filename": f"fastmcp-{item}.tar.gz",
                        "upload-time": "2026-12-22T12:00:00Z",
                    }
                    for item in versions
                ],
            },
        )

    monkeypatch.setattr(
        releases,
        "_client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(pypi)),
    )
    dg.Definitions.validate_loadable(dagster_feed.defs)

    def evaluate(cursor=None):
        with dg.build_sensor_context(cursor=cursor) as context:
            return dagster_feed.check_pypi.evaluate_tick(context)

    seed = await asyncio.to_thread(evaluate)
    assert seed.cursor and not seed.run_requests
    update = await asyncio.to_thread(evaluate, seed.cursor)
    assert update.cursor and update.cursor != seed.cursor
    [request] = update.run_requests
    assert request.run_key == f"{releases.RELEASE_EVENT}:{version}"
    repeat = await asyncio.to_thread(evaluate, update.cursor)
    assert not repeat.run_requests and repeat.skip_message == "No changes on PyPI."

    app = create_server(tmp_path / "agenda.db").http_app()
    async with serve(app) as (base, _), asyncio.timeout(12):
        endpoint = base + "/mcp"
        monkeypatch.delenv("CRONCIERGE_FEED_URL", raising=False)
        monkeypatch.delenv("CRONCIERGE_FEED_TOKEN", raising=False)
        monkeypatch.setattr(dagster_feed, "LOCAL", endpoint)
        async with Client(endpoint, extensions=[EventsClientExtension()]) as client:
            topic = "fastmcp-releases"
            feed = subscribe_events(client, "message.published", {"topic": topic})
            async with aclosing(aiter(feed)) as stream, asyncio.TaskGroup() as tasks:
                received = tasks.create_task(anext(stream))
                while feed.cursor is None:
                    await asyncio.sleep(0.01)
                result = await asyncio.to_thread(
                    dagster_feed.announce_release.execute_in_process,
                    run_config=request.run_config,
                )
                assert result.success
                event = await received
                assert event.event_id == result.output_for_node("publish_release")
                assert event.data == {
                    "topic": topic,
                    "message": f"FastMCP {version} is available on PyPI.",
                    "context": {
                        "version": version,
                        "url": f"https://pypi.org/project/fastmcp/{version}/",
                    },
                }
