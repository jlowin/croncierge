"""A job and a running Dagster trigger for each configured polling feed."""

import asyncio
import time
from contextlib import ExitStack
from dataclasses import dataclass
from hashlib import sha256

import dagster as dg

from ._producers import check, worker_store
from ._registrations import Registration, registry_schema
from .sqlite import SQLStore
from .store import AlreadyRunning


def snapshot() -> str:
    registrations = [
        Registration.of(feed, every)
        for feed, every in worker_store().registered_polls()
    ]
    return registry_schema.dump_json(registrations).decode()


def _request(instance: dg.DagsterInstance, name: str) -> dg.RunRequest | None:
    """Keep at most one outstanding sensor request and retry interrupted runs.

    Dagster remembers even failed run keys. Using the predecessor's run ID lets
    the next evaluation retry immediately after failure. Evaluations that race
    to launch the same successor still produce one key.
    """
    runs = instance.get_runs(filters=dg.RunsFilter(job_name=name), limit=1)
    if runs and not runs[0].is_finished:
        return None
    previous = runs[0].run_id if runs else "first"
    return dg.RunRequest(job_name=name, run_key=f"{name}:{previous}")


@dataclass
class FeedComponent(dg.Component):
    """An active feed instance. Load its settings and cursor only at execution."""

    registration: Registration

    def _due(self, store: SQLStore, now: float):
        reg = self.registration
        target = store.poll_target(reg.id, reg.revision, reg.every)
        if not target:
            return None
        feed, cursor, checked, retry_after = target
        if feed.name != reg.name or now < retry_after:
            return None
        if checked is not None:
            # Cron ticks are fixed UTC slots, independent of worker startup time.
            # Arbitrary intervals measure elapsed seconds, including across DST.
            deadline = (
                (checked // reg.every + 1) * reg.every
                if reg.cron
                else checked + reg.every
            )
            if now < deadline:
                return None
        return feed, cursor

    def _execute(self) -> None:
        store = worker_store()
        # The daemon can have multiple requests in flight (or a manual rerun).
        # Recheck the current generation and due time under the per-feed lock.
        identity = sha256(self.registration.id.encode()).hexdigest()[:32]
        with ExitStack() as stack:
            try:
                stack.enter_context(store.own_timer(suffix=f".{identity}.lock"))
            except AlreadyRunning:
                return
            if target := self._due(store, time.time()):
                feed, cursor = target
                saved = asyncio.run(check(store, feed, cursor, environment=True))
                if not saved and store.poll_target(
                    feed.id, feed.revision, self.registration.every
                ):
                    raise dg.Failure("The upstream feed check failed.")

    def build_defs(
        self, context: dg.ComponentLoadContext | None = None
    ) -> dg.Definitions:
        reg = self.registration

        @dg.op(name=f"{reg.job}_check")
        def check_feed() -> None:
            self._execute()

        @dg.job(
            name=reg.job,
            executor_def=dg.in_process_executor,
            tags={
                "croncierge/feed": reg.name,
                "croncierge/id": reg.id,
                "croncierge/revision": str(reg.revision),
            },
        )
        def job():
            check_feed()

        if cron := reg.cron:

            @dg.schedule(
                name=reg.trigger,
                job=job,
                cron_schedule=cron,
                execution_timezone="UTC",
                default_status=dg.DefaultScheduleStatus.RUNNING,
            )
            def schedule():
                if self._due(worker_store(), time.time()):
                    return dg.RunRequest()
                return dg.SkipReason("Feed disabled, already checked or backing off.")

            return dg.Definitions(jobs=[job], schedules=[schedule])

        @dg.sensor(
            name=reg.trigger,
            job=job,
            minimum_interval_seconds=max(1, min(60, int(reg.every))),
            default_status=dg.DefaultSensorStatus.RUNNING,
        )
        def interval(context: dg.SensorEvaluationContext):
            if self._due(worker_store(), time.time()):
                return _request(context.instance, reg.job)
            return dg.SkipReason("Waiting for the next check.")

        return dg.Definitions(jobs=[job], sensors=[interval])


def definitions(manifest: str) -> dg.Definitions:
    """Build without opening the broker database or loading operators' secrets."""
    parts = []
    initial = {}
    for reg in registry_schema.validate_json(manifest):
        part = FeedComponent(reg).build_defs()
        parts.append(part)
        if reg.cron:
            initial[reg] = part.resolve_job_def(reg.job)
    if initial:
        # A daily check needs an initial observation before the next midnight.
        @dg.sensor(
            jobs=list(initial.values()),
            minimum_interval_seconds=15,
            default_status=dg.DefaultSensorStatus.RUNNING,
        )
        def croncierge_initialize(context: dg.SensorEvaluationContext):
            for feed, every in worker_store().registered_polls(pending=True):
                if job := initial.get(Registration.of(feed, every)):
                    request = _request(context.instance, job.name)
                    if request:
                        yield request

        parts.append(dg.Definitions(sensors=[croncierge_initialize]))
    return dg.Definitions.merge(*parts)
