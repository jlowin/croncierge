"""Exercise preview startup and shutdown with a real authenticated MCP broker."""

import asyncio
import os
import signal
from collections.abc import Callable
from contextlib import asynccontextmanager
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import httpx2
import pytest
from fastmcp import Client


async def test_preview_listens_before_starting_dagster_and_stops_cleanly(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    dagster_preview = import_module("examples.dagster_preview")
    preview_home = tmp_path / "preview"
    preview_home.mkdir()
    regular_home = tmp_path / "existing"
    regular_home.mkdir()
    regular_db = regular_home / "agenda.db"
    regular_db.write_bytes(b"existing data")
    original_token = "existing-broker-token"
    monkeypatch.setenv("DAGSTER_HOME", str(regular_home))
    monkeypatch.setenv("CRONCIERGE_DB", str(regular_db))
    monkeypatch.setenv("CRONCIERGE_TOKEN", original_token)
    monkeypatch.setenv("CRONCIERGE_FEED_TOKEN", original_token)
    monkeypatch.setenv("CRONCIERGE_FEED_URL", "http://127.0.0.1:1/mcp")

    printed = []
    startup = []

    @asynccontextmanager
    async def dagster(home, endpoint, token):
        assert home == preview_home and token != original_token
        startup.append((endpoint, token))
        async with httpx2.AsyncClient(trust_env=False) as http:
            for headers in ({}, {"Authorization": f"Bearer {original_token}"}):
                response = await http.post(endpoint, json={}, headers=headers)
                assert response.status_code == 401

        receipts = {}
        async with Client(endpoint, auth=token) as client:
            for topic in ("fastmcp-report", "fastmcp-releases"):
                result = await client.call_tool(
                    "publish", {"topic": topic, "message": f"Preview event for {topic}"}
                )
                assert result.structured_content is not None
                receipts[topic] = result.structured_content["event_id"]

        async def wait():
            async with asyncio.timeout(5):
                while True:
                    printed.append(capsys.readouterr())
                    stdout = "".join(part.out for part in printed)
                    if all(
                        f'"eventId": "{event_id}"' in stdout
                        for event_id in receipts.values()
                    ):
                        return 0
                    await asyncio.sleep(0.01)

        yield (
            "http://127.0.0.1:1/assets/fastmcp_release_report",
            SimpleNamespace(wait=wait),
        )

    monkeypatch.setattr(dagster_preview, "dagster", dagster)
    async with asyncio.timeout(40):
        await dagster_preview.run(preview_home, open_browser=False)

    [(endpoint, token)] = startup
    printed.append(capsys.readouterr())
    output = "".join(part.out + part.err for part in printed)
    assert token not in output and original_token not in output
    assert "Listening on fastmcp-report, fastmcp-releases via MCP push." in output
    assert (preview_home / "agenda.db").is_file()
    assert list(regular_home.iterdir()) == [regular_db]
    assert regular_db.read_bytes() == b"existing data"

    local = urlsplit(endpoint)
    with pytest.raises(OSError):
        await asyncio.open_connection(local.hostname, local.port)


@pytest.mark.skipif(os.name != "posix", reason="POSIX signal handlers")
async def test_preview_allows_cleanup_after_interrupt_then_hangup(
    tmp_path, monkeypatch
):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    dagster_preview = import_module("examples.dagster_preview")
    callbacks: dict[int, Callable[[], None]] = {}
    monkeypatch.setattr(
        asyncio.get_running_loop(), "add_signal_handler", callbacks.__setitem__
    )
    started = asyncio.Event()
    cleaning = asyncio.Event()
    finish_cleanup = asyncio.Event()
    cancellation_counts = []

    async def run(home: Path, *, open_browser: bool):
        assert home == tmp_path and not open_browser
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await finish_cleanup.wait()
            task = asyncio.current_task()
            assert task is not None
            cancellation_counts.append(task.cancelling())

    monkeypatch.setattr(dagster_preview, "run", run)
    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        tasks.create_task(dagster_preview.preview(tmp_path, open_browser=False))
        await started.wait()
        callbacks[signal.SIGINT]()
        await cleaning.wait()
        callbacks[signal.SIGHUP]()
        finish_cleanup.set()

    assert cancellation_counts == [1]
