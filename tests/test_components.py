"""Run the real Dagster definitions against a broker database and local sources."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from threading import Event
from types import SimpleNamespace

import dagster as dg
import httpx2
import pytest
from fastmcp import Client

from croncierge import Batch, Croncierge, Feed, SQLiteStore, _components, _producers
from croncierge._components import FeedComponent, definitions, snapshot
from croncierge._producers import worker_store
from croncierge._registrations import Registration
from croncierge.definitions import Definition

NOW = datetime(2026, 1, 30, 8, 0, tzinfo=UTC)


@pytest.fixture
def store(tmp_path, monkeypatch):
    path = tmp_path / "broker.db"
    monkeypatch.setenv("CRONCIERGE_DB", str(path))
    for key in ("POSTGRES_DSN", "FEED_ORIGINS", "FEEDS_MODULE"):
        monkeypatch.delenv("CRONCIERGE_" + key, raising=False)
    return SQLiteStore(path)


def add(store, name="updates", package="fastmcp", every="10m"):
    feed = Definition.create(
        name, type="pypi", now=NOW, config={"package": package, "every": every}
    )
    store.create(feed)
    source = feed.public_source
    assert source
    store.schedule_polls([*store.registered_polls(), (feed, source[1])])
    return feed


def registration(store, feed):
    return next(
        Registration.of(row, seconds)
        for row, seconds in store.registered_polls()
        if row.id == feed.id
    )


@pytest.mark.parametrize(
    ("seconds", "cron"),
    [
        (60, "* * * * *"),
        (600, "*/10 * * * *"),
        (1800, "*/30 * * * *"),
        (3600, "0 */1 * * *"),
        (21600, "0 */6 * * *"),
        (86400, "0 0 * * *"),
        (15, None),
        (90, None),
        (420, None),
        (259200, None),
    ],
)
def test_interval_has_exactly_one_running_trigger(seconds, cron):
    reg = Registration(id="a", revision=0, name="pkg", every=seconds)
    component = FeedComponent(reg)
    assert isinstance(component, dg.Component)
    defs = component.build_defs()
    dg.Definitions.validate_loadable(defs)
    assert [j.name for j in defs.jobs or []] == [reg.job]
    if cron:
        [schedule] = list(defs.schedules or [])
        assert isinstance(schedule, dg.ScheduleDefinition)
        assert schedule.name == reg.trigger
        assert schedule.cron_schedule == cron
        assert schedule.default_status == dg.DefaultScheduleStatus.RUNNING
        assert schedule.execution_timezone == "UTC"
        assert not defs.sensors
    else:
        [sensor] = list(defs.sensors or [])
        assert sensor.name == reg.trigger
        assert sensor.default_status == dg.DefaultSensorStatus.RUNNING
        assert not defs.schedules


def test_manifest_is_minimal_and_multi_feed_names_are_unique(store):
    fast = add(store, "latest.news")
    other = add(store, "latest-news", "unlisted-package", "3d")
    slow = add(store, "latest_news", "slow", "30m")
    manifest = snapshot()
    assert all(
        set(row) == {"id", "revision", "name", "every"} for row in json.loads(manifest)
    )
    assert "unlisted-package" not in manifest
    assert manifest == snapshot()
    loaded = definitions(manifest)
    dg.Definitions.validate_loadable(loaded)
    jobs = {j.name for j in loaded.jobs or []}
    assert jobs == {registration(store, feed).job for feed in (fast, other, slow)}
    assert len(jobs) == 3
    with (
        dg.DagsterInstance.ephemeral() as instance,
        dg.build_sensor_context(instance=instance) as context,
    ):
        requests = loaded.resolve_sensor_def("croncierge_initialize").evaluate_tick(
            context
        )
    assert requests.run_requests
    assert {r.job_name for r in requests.run_requests} == {
        registration(store, feed).job for feed in (fast, slow)
    }

    with store._transaction(write=True) as db:
        db.execute("UPDATE feeds SET body='bad' WHERE name=?", (fast.name,))
    remaining = definitions(snapshot())
    dg.Definitions.validate_loadable(remaining)
    assert len(list(remaining.jobs or [])) == 2


def test_elapsed_three_days_crosses_month_and_survives_restart(store):
    feed = add(store, every="3d")
    reg = registration(store, feed)
    component = FeedComponent(reg)
    assert store.record(
        feed, {}, previous=None, position="baseline", now=NOW, poll_retry_after=0
    )
    reopened = worker_store()
    when = datetime(2026, 2, 2, 8, 0, tzinfo=UTC).timestamp()
    assert component._due(reopened, when - 1) is None
    assert component._due(reopened, when) == (feed, "baseline")


def test_schedule_uses_utc_slots_and_preserves_source_backoff(store):
    feed = add(store)
    component = FeedComponent(registration(store, feed))
    start = NOW.replace(minute=10, second=20)
    assert store.record(
        feed, {}, previous=None, position="1", now=start, poll_retry_after=0
    )
    boundary = NOW.replace(minute=20).timestamp()
    assert component._due(store, boundary - 1) is None
    assert component._due(store, boundary)
    assert store.record(
        feed, {}, previous="1", position="1", now=NOW, poll_retry_after=boundary + 3600
    )
    assert component._due(store, boundary + 3599) is None
    assert component._due(store, boundary + 3600)


def test_initial_read_only_once_and_retry_is_redacted(store, monkeypatch, caplog):
    now = NOW
    clock = SimpleNamespace(
        time=lambda: now.timestamp(), now=lambda tz: now.astimezone(tz)
    )
    monkeypatch.setattr(_components, "time", clock)
    monkeypatch.setattr(_producers, "time", clock)
    monkeypatch.setattr(_producers, "datetime", clock)

    feed = add(store)
    reg = registration(store, feed)
    loaded = definitions(snapshot())
    job = loaded.resolve_job_def(reg.job)
    calls = []

    async def read(self, cursor):
        calls.append(cursor)
        if cursor is None:
            return Batch("observed")
        httpx2.Response(
            429,
            request=httpx2.Request("GET", "https://example.com/?key=redact-me"),
            headers={"Retry-After": "3600"},
        ).raise_for_status()

    monkeypatch.setattr(Feed, "read", read)
    assert job.execute_in_process().success
    with (
        dg.DagsterInstance.ephemeral() as instance,
        dg.build_sensor_context(instance=instance) as context,
    ):
        assert (
            not loaded.resolve_sensor_def("croncierge_initialize")
            .evaluate_tick(context)
            .run_requests
        )
    next_check = NOW + timedelta(minutes=10)
    now = next_check - timedelta(seconds=1)
    assert job.execute_in_process().success
    assert calls == [None]
    now = next_check
    assert not job.execute_in_process(raise_on_error=False).success
    assert calls == [None, "observed"]
    assert "redact-me" not in caplog.text
    status = store.poll_status(feed)
    assert status and status.status == "retrying" and status.last_success_at == NOW
    assert store.position(feed) == "observed"
    now += timedelta(minutes=10)
    with dg.build_schedule_context() as context:
        result = loaded.resolve_schedule_def(reg.trigger).evaluate_tick(context)
        assert not result.run_requests


@pytest.mark.parametrize(
    "change", ["pause", "delete", "replace", "revoke", "reschedule"]
)
async def test_in_flight_and_queued_jobs_cannot_overwrite_later_edits(
    store, monkeypatch, change
):
    feed = add(store)
    reg = registration(store, feed)
    job = definitions(snapshot()).resolve_job_def(reg.job)
    started, release = Event(), Event()
    calls = []

    async def read(self, cursor):
        calls.append(cursor)
        started.set()
        assert await asyncio.to_thread(release.wait, 10)
        return Batch("old")

    monkeypatch.setattr(Feed, "read", read)
    pending = asyncio.create_task(asyncio.to_thread(job.execute_in_process))
    try:
        assert await asyncio.to_thread(started.wait, 8)
        # An overlapping manual run must neither start another read nor fail.
        await asyncio.to_thread(FeedComponent(reg)._execute)
        assert calls == [None]
        if change in {"delete", "replace"}:
            store.delete(feed.name)
            if change == "replace":
                add(store)
        elif change == "revoke":
            store.schedule_polls([])
        else:
            server = Croncierge(store=store, scheduler="dagster")
            if change == "pause":
                await server.update_feed(feed.name, paused=True)
            else:
                await server.update_feed(feed.name, config={"every": "30m"})
                store.schedule_polls([(store.get(feed.name), 1800)])
    finally:
        release.set()
    assert (await pending).success
    assert (await asyncio.to_thread(job.execute_in_process)).success
    assert calls == [None]
    assert store.position(feed) is None
    assert not any(
        item.job == reg.job
        for item in (
            Registration.of(row, every) for row, every in store.registered_polls()
        )
    )


async def test_mcp_preview_clocks_and_topics_never_activate_dagster(tmp_path):
    path = tmp_path / "server.db"
    server = Croncierge(path)
    async with Client(server) as client:
        await client.call_tool(
            "create_pypi_feed",
            {"name": "preview", "package": "fastmcp", "preview": True},
        )
        await client.call_tool("create_clock", {"name": "timer", "when": "every 5m"})
        await client.call_tool("create_topic", {"name": "review", "inbox": True})
        await client.call_tool("publish", {"feed": "review", "message": "ready"})
        assert len((await server.list_events("review")).events) == 1
    assert not SQLiteStore(path).registered_polls()
    assert not path.with_name("server.db.dagster").exists()


@pytest.mark.parametrize("every", ["3d", "10m"])
def test_sensor_requests_are_deduplicated_and_recover_from_interruption(store, every):
    from croncierge._embedded import _recover_runs

    feed = add(store, every=every)
    reg = registration(store, feed)
    loaded = definitions(snapshot())
    sensor = loaded.resolve_sensor_def(
        "croncierge_initialize" if reg.cron else reg.trigger
    )
    job = loaded.resolve_job_def(reg.job)
    with dg.DagsterInstance.ephemeral() as instance:

        def tick():
            with dg.build_sensor_context(instance=instance) as context:
                return sensor.evaluate_tick(context).run_requests or []

        [initial] = tick()
        assert initial.run_key == tick()[0].run_key
        running = instance.create_run_for_job(
            job, status=dg.DagsterRunStatus.STARTED, tags=job.tags
        )
        assert not tick()
        _recover_runs(instance)
        failed = instance.get_run_by_id(running.run_id)
        assert failed and failed.status == dg.DagsterRunStatus.FAILURE
        [retry] = tick()
        assert retry.run_key != initial.run_key
        assert retry.run_key == tick()[0].run_key
