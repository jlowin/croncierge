"""Exercise the real control pipe and process group with a tiny guard stand-in."""

import asyncio
import os
import signal

import pytest

from croncierge import _embedded
from croncierge._embedded import EmbeddedDagster

pytestmark = pytest.mark.skipif(os.name != "posix", reason="private Unix sockets")


@pytest.fixture
def broker(tmp_path, monkeypatch):
    guard = tmp_path / "guard.py"
    guard.write_text(
        """
import os, sys
from pathlib import Path

path = Path(os.environ["CRONCIERGE_DB"])
assert path.is_absolute() and os.getcwd() == "/"
assert os.environ["DAGSTER_HOME"] == str(path) + ".dagster"
assert os.getsid(0) == os.getpid()
assert "CRONCIERGE_TOKEN" not in os.environ
assert "CRONCIERGE_WEBHOOK_KEY" not in os.environ
assert "PYTHONPATH" not in os.environ
assert os.environ["CUSTOM"] == "ok"
assert sys.argv[1] == "example.defs"

def record(action):
    with path.open("a") as log:
        print(action, os.getpid(), file=log)

record("start")
if path.with_suffix(".blocked").exists():
    os.read(0, 1)
else:
    print("ready", flush=True)
    while os.read(0, 1):
        record("reload")
        print("ready", flush=True)
record("stop")
"""
    )
    monkeypatch.setattr(_embedded, "__file__", str(guard))
    monkeypatch.setenv("CRONCIERGE_TOKEN", "private")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    return EmbeddedDagster(
        tmp_path / "control.log",
        env={"CUSTOM": "ok", "CRONCIERGE_WEBHOOK_KEY": "private", "DAGSTER_HOME": "/"},
        module="example.defs",
    )


async def wait_until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.01)


async def test_idle_burst_reload_stop_and_reactivate(broker):
    path = broker.database
    async with broker:
        broker.changed(False)
        await asyncio.sleep(0.05)
        assert broker.status == "idle" and not path.exists()
        broker.changed(True)
        await wait_until(lambda: broker.status == "ready")
        for _ in range(10):
            broker.changed(True)
        await wait_until(lambda: "reload" in path.read_text())
        broker.changed(False)
        await wait_until(lambda: broker.status == "idle")
        broker.changed(True)
        await wait_until(lambda: broker.status == "ready")
    assert broker.status == "idle"
    rows = [line.split() for line in path.read_text().splitlines()]
    assert [op for op, pid in rows] == ["start", "reload", "stop", "start", "stop"]
    assert rows[0][1] == rows[1][1] != rows[3][1]


async def test_guard_crash_restarts_without_another_change(broker, caplog):
    async with broker:
        broker.changed(True)
        await wait_until(lambda: broker.status == "ready")
        pid = int(broker.database.read_text().split()[1])
        os.kill(pid, signal.SIGKILL)
        await wait_until(lambda: broker.status == "retrying")
        await wait_until(lambda: broker.status == "ready")
    assert broker.database.read_text().count("start") == 2
    assert "Retrying" in caplog.text
    assert "private" not in caplog.text


async def test_stop_during_startup(broker):
    broker.database.with_suffix(".blocked").touch()
    async with asyncio.timeout(3), broker:
        broker.changed(True)
        await wait_until(broker.database.exists)
        assert broker.status == "starting"
    assert "stop" in broker.database.read_text()
