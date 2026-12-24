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

from croncierge import Batch, Message, create_server, feed, releases

dg = pytest.importorskip("dagster")
adapter = import_module("croncierge.dagster")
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
    monkeypatch.setattr(adapter, "Client", client)
    with pytest.raises(ValueError, match=error):
        adapter.publisher()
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
    client.return_value.call_tool = publish
    monkeypatch.setattr(adapter, "Client", client)

    @feed("remote-test", every=30)
    async def release_notice(cursor):
        message = Message(
            topic=dagster_feed.TOPIC,
            message=f"FastMCP {version} is available on PyPI.",
            context={"version": version, "url": url},
        )
        return Batch(version, {version: message})

    with dg.build_sensor_context() as context:
        requests = (
            adapter.feed_sensor(release_notice).evaluate_tick(context).run_requests
        )
    assert requests is not None
    [request] = requests
    assert token not in str(request.run_config)
    result = adapter.publish_message.execute_in_process(run_config=request.run_config)
    assert result.success and result.output_for_node("publish") == event_id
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
        for event in result.events_for_node("publish")
        if event.event_type == dg.DagsterEventType.STEP_OUTPUT
    ]
    assert {
        key: value.value for key, value in output.step_output_data.metadata.items()
    } == {
        "event_id": event_id,
        "topic": dagster_feed.TOPIC,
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
    assert dagster_feed.check_pypi.name == "check_pypi"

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
    assert not repeat.run_requests and repeat.skip_message

    app = create_server(tmp_path / "agenda.db").http_app()
    async with serve(app) as (base, _), asyncio.timeout(12):
        endpoint = base + "/mcp"
        monkeypatch.delenv("CRONCIERGE_FEED_URL", raising=False)
        monkeypatch.delenv("CRONCIERGE_FEED_TOKEN", raising=False)
        monkeypatch.setattr(adapter, "LOCAL", endpoint)
        async with Client(endpoint, extensions=[EventsClientExtension()]) as client:
            topic = "fastmcp-releases"
            feed = subscribe_events(client, "message.published", {"topic": topic})
            async with aclosing(aiter(feed)) as stream, asyncio.TaskGroup() as tasks:
                received = tasks.create_task(anext(stream))
                while feed.cursor is None:
                    await asyncio.sleep(0.01)
                result = await asyncio.to_thread(
                    adapter.publish_message.execute_in_process,
                    run_config=request.run_config,
                )
                assert result.success
                event = await received
                assert event.event_id == result.output_for_node("publish")
                assert event.data == {
                    "topic": topic,
                    "message": f"FastMCP {version} is available on PyPI.",
                    "context": {
                        "version": version,
                        "url": f"https://pypi.org/project/fastmcp/{version}/",
                    },
                }


@pytest.mark.parametrize(
    ("receipt", "expected"),
    [
        ({"topic": "inventory", "event_id": "local-event"}, "local-event"),
        ({"topic": "other", "event_id": "local-event"}, None),
        ({"topic": "inventory", "event_id": ""}, None),
        (None, None),
    ],
    ids=["valid-receipt", "wrong-topic", "blank-id", "missing-receipt"],
)
async def test_publish_helper_validates_receipt_and_uses_explicit_client(
    monkeypatch, receipt, expected
):
    default_broker = MagicMock()
    monkeypatch.setattr(adapter, "publisher", default_broker)
    message = Message(topic="inventory", message="Stock updated")
    client = MagicMock(spec=Client)
    call = AsyncMock(return_value=MagicMock(structured_content=receipt))
    client.call_tool = call

    if expected is None:
        with pytest.raises(ValueError, match="invalid publication receipt"):
            await adapter.publish(message, client=client)
    else:
        assert await adapter.publish(message, client=client) == expected

    call.assert_awaited_once_with(
        "publish", {"topic": "inventory", "message": "Stock updated", "context": {}}
    )
    default_broker.assert_not_called()
