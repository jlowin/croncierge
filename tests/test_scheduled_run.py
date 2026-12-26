"""Opt in with CRONCIERGE_TEST_DAGSTER=1 to start a real local Dagster daemon."""

import asyncio
import os
from collections.abc import AsyncGenerator, Awaitable
from contextlib import aclosing, asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from textwrap import dedent
from uuid import uuid4

import pytest
from dagster import (
    DagsterEventType,
    DagsterInstance,
    DagsterRun,
    DagsterRunStatus,
    RunsFilter,
)
from fastmcp import Client
from fastmcp_events import EventOccurrence, EventsClientExtension, subscribe_events

from croncierge import FEED_EVENT, Croncierge, SQLiteStore
from croncierge.storage import History

pytestmark = [
    pytest.mark.skipif(os.name != "posix", reason="requires private Unix sockets"),
    pytest.mark.skipif(
        os.getenv("CRONCIERGE_TEST_DAGSTER") != "1",
        reason="set CRONCIERGE_TEST_DAGSTER=1 to run the embedded daemon smoke test",
    ),
]


@pytest.fixture
def probe_module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    module = f"croncierge_test_probe_{uuid4().hex}"
    (tmp_path / f"{module}.py").write_text(
        dedent('''\
            import os
            from pathlib import Path
            from typing import Literal

            from pydantic import BaseModel

            from croncierge import Batch, Feed, FeedType, Message


            class ProbeSettings(BaseModel):
                """Read a test fixture on disk."""

                fixture: Literal["first", "second"]
                every: Literal[15, 60] = 15


            class Probe(Feed):
                async def poll(self, cursor):
                    fixture = Path(__file__).with_name(f"{self.name}.txt")
                    version, text = fixture.read_text(encoding="utf-8").split("\\n", 1)
                    if cursor == version:
                        return Batch(version)
                    message = Message(
                        topic=self.name,
                        message=text,
                        context={
                            "previous_cursor": cursor,
                            "pid": os.getpid(),
                            "process_group": os.getpgrp(),
                        },
                    )
                    return Batch(version, {version: message})


            def build(settings: ProbeSettings) -> Probe:
                return Probe(settings.fixture, every=settings.every)


            feed_types = [FeedType("probe", ProbeSettings, build)]
            '''),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    return module


@pytest.fixture
def broker(tmp_path: Path, probe_module: str) -> Croncierge:
    return Croncierge(
        tmp_path / "broker.db",
        scheduler="embedded",
        catalog=False,
        feed_module=probe_module,
        dagster_env={"PYTHONPATH": str(tmp_path)},
    )


def write_fixture(path: Path, name: str, version: str, message: str) -> None:
    pending = path / f"{name}.pending"
    pending.write_text(f"{version}\n{message}", encoding="utf-8")
    pending.replace(path / f"{name}.txt")


@asynccontextmanager
async def push_events(
    client: Client, feeds: list[str]
) -> AsyncGenerator[
    tuple[AsyncGenerator[EventOccurrence, None], asyncio.Task[EventOccurrence]], None
]:
    subscription = subscribe_events(
        client, FEED_EVENT, {"feeds": feeds}, delivery="push"
    )
    async with aclosing(aiter(subscription)) as stream, asyncio.TaskGroup() as tasks:
        pending = tasks.create_task(anext(stream))
        async with asyncio.timeout(10):
            while subscription.cursor is None:
                assert not pending.done(), "MCP push ended before it became active"
                await asyncio.sleep(0.01)
        yield stream, pending


async def receive(
    pending: Awaitable[EventOccurrence], phase: str, *, timeout: int = 110
) -> EventOccurrence:
    try:
        return await asyncio.wait_for(pending, timeout=timeout)
    except TimeoutError:
        pytest.fail(f"No MCP push event while {phase}. See embedded Dagster logs.")


async def find_run(instance: DagsterInstance, event: EventOccurrence) -> DagsterRun:
    name = event.data["feed"]
    worker_pid = event.data["payload"]["context"]["pid"]
    runs = []
    try:
        async with asyncio.timeout(20):
            while True:
                runs = instance.get_runs(
                    filters=RunsFilter(tags={"croncierge/feed": name})
                )
                for run in runs:
                    if run.status != DagsterRunStatus.SUCCESS:
                        continue
                    steps = instance.get_records_for_run(
                        run.run_id, of_type=DagsterEventType.STEP_SUCCESS
                    )
                    if any(
                        (step := item.event_log_entry.dagster_event)
                        and step.pid == worker_pid
                        for item in steps.records
                    ):
                        assert run.job_name.startswith(f"feed_{name}_")
                        return run
                await asyncio.sleep(0.25)
    except TimeoutError:
        seen = [(run.job_name, run.run_id, run.status.value) for run in runs]
        pytest.fail(f"No successful Dagster job for {name} worker {worker_pid}: {seen}")


async def wait_for_exit(group: int) -> None:
    try:
        async with asyncio.timeout(25):
            while True:
                try:
                    os.killpg(group, 0)
                except ProcessLookupError:
                    return
                await asyncio.sleep(0.25)
    except TimeoutError:
        pytest.fail(
            f"Embedded Dagster process group {group} survived last feed deletion."
        )


async def test_native_dagster_runs_new_feeds_and_pushes_durable_events(
    tmp_path: Path, broker: Croncierge
) -> None:
    path = tmp_path / "broker.db"
    dagster_home = tmp_path / "broker.db.dagster"

    async with Client(broker, extensions=[EventsClientExtension()]) as client:
        assert "create_probe_feed" in {tool.name for tool in await client.list_tools()}
        async with push_events(client, ["first", "second"]) as (stream, pending):
            assert not dagster_home.exists(), "Dagster started with no polling feeds"

            write_fixture(tmp_path, "first", "1", "first sample")
            await client.call_tool(
                "create_probe_feed",
                {"name": "first", "fixture": "first", "inbox": True},
            )
            first = await receive(pending, "starting the first native job")
            assert first.name == FEED_EVENT and first.data["feed"] == "first"
            assert first.data["payload"]["message"] == "first sample"
            context = first.data["payload"]["context"]
            assert context["previous_cursor"] is None
            assert context["pid"] != os.getpid()
            group = context["process_group"]
            assert isinstance(group, int) and group > 1 and group != os.getpgrp()
            os.killpg(group, 0)

            with DagsterInstance.from_config(str(dagster_home)) as instance:
                first_run = await find_run(instance, first)
                assert {
                    "SENSOR",
                    "SCHEDULER",
                } <= instance.get_daemon_heartbeats().keys()

                write_fixture(tmp_path, "second", "1", "second sample")
                await client.call_tool(
                    "create_probe_feed",
                    {"name": "second", "fixture": "second", "inbox": True},
                )
                write_fixture(tmp_path, "first", "2", "next first sample")
                observed = {}
                for _ in range(2):
                    event = await receive(anext(stream), "reloading native definitions")
                    observed[event.data["feed"]] = event
                assert set(observed) == {"first", "second"}
                assert (
                    observed["first"].data["payload"]["message"] == "next first sample"
                )
                assert observed["second"].data["payload"]["message"] == "second sample"
                assert (
                    observed["first"].data["payload"]["context"]["previous_cursor"]
                    == "1"
                )
                for event in observed.values():
                    assert event.data["payload"]["context"]["process_group"] == group
                next_first_run, second_run = await asyncio.gather(
                    find_run(instance, observed["first"]),
                    find_run(instance, observed["second"]),
                )
                runs = (first_run, next_first_run, second_run)
                assert len({run.run_id for run in runs}) == 3
                for run in runs:
                    assert (
                        run.tags.get("dagster/sensor_name") == f"{run.job_name}_sensor"
                    )

        store = SQLiteStore(path)
        for name, pushed, position in (
            ("first", [first, observed["first"]], "2"),
            ("second", [observed["second"]], "1"),
        ):
            result = await client.call_tool("list_events", {"feed": name})
            history = History.model_validate(result.structured_content)
            assert [e.event_id for e in history.events] == [e.event_id for e in pushed]
            assert [e.data.model_dump(mode="json") for e in history.events] == [
                e.data for e in pushed
            ]
            assert store.position(store.get(name)) == position

        assert (await client.call_tool("delete_feed", {"name": "first"})).data is True
        os.killpg(group, 0)
        assert (await client.call_tool("delete_feed", {"name": "second"})).data is True
        await wait_for_exit(group)


async def test_native_minute_schedule_pushes_a_scheduled_event(
    tmp_path: Path, broker: Croncierge
) -> None:
    dagster_home = tmp_path / "broker.db.dagster"
    async with (
        Client(broker, extensions=[EventsClientExtension()]) as client,
        push_events(client, ["first"]) as (stream, pending),
    ):
        write_fixture(tmp_path, "first", "1", "initial sample")
        await client.call_tool(
            "create_probe_feed",
            {"name": "first", "fixture": "first", "every": 60, "inbox": True},
        )
        first = await receive(pending, "initializing the minute feed")
        assert first.data["payload"]["message"] == "initial sample"
        write_fixture(tmp_path, "first", "2", "scheduled sample")
        scheduled = await receive(
            anext(stream), "waiting for a UTC minute tick", timeout=145
        )
        assert scheduled.name == FEED_EVENT and scheduled.data["feed"] == "first"
        assert scheduled.data["payload"]["message"] == "scheduled sample"
        assert scheduled.data["payload"]["context"]["previous_cursor"] == "1"

        with DagsterInstance.from_config(str(dagster_home)) as instance:
            run = await find_run(instance, scheduled)
            assert run.tags.get("dagster/schedule_name") == f"{run.job_name}_schedule"
            scheduled_at = datetime.fromisoformat(
                run.tags[".dagster/scheduled_execution_time"]
            )
            assert scheduled_at.tzinfo == UTC
            assert scheduled_at.second == scheduled_at.microsecond == 0

        result = await client.call_tool("list_events", {"feed": "first"})
        history = History.model_validate(result.structured_content)
        assert [item.event_id for item in history.events] == [
            first.event_id,
            scheduled.event_id,
        ]
