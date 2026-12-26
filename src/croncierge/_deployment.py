"""Keep a dedicated Dagster code location in sync with broker registrations."""

import asyncio
import logging
from contextlib import suppress

from ._location import DagsterDeployment
from ._registrations import Registration

logger = logging.getLogger(__name__)


class DeploymentSync:
    def __init__(self, deployment: DagsterDeployment):
        self.deployment = deployment
        self.status = "idle"
        self._desired: frozenset[Registration] | None = None
        self._change = asyncio.Event()

    def changed(self, desired: frozenset[Registration]) -> None:
        if desired != self._desired:
            self.status = "starting"
            self._desired = desired
            self._change.set()

    async def _sync(self, desired: frozenset[Registration]) -> None:
        jobs = {reg.job for reg in desired}
        schedules = {reg.trigger for reg in desired if reg.cron}
        sensors = {reg.trigger for reg in desired if not reg.cron}
        if schedules:
            sensors.add("croncierge_initialize")
        if self.deployment.plus:
            jobs.add("croncierge_refresh")

        async def loaded() -> bool:
            return await self.deployment.verify(
                jobs, schedules=schedules, sensors=sensors
            )

        if await loaded():
            return
        if self.deployment.plus:
            await self.deployment.materialize_state()
        await self.deployment.refresh()
        async with asyncio.timeout(60):
            while not self._change.is_set() and not await loaded():
                await asyncio.sleep(2)

    async def run(self) -> None:
        """Serialize publication, including edits received during a slow refresh."""
        backoff = 1
        while True:
            await self._change.wait()
            self._change.clear()
            assert self._desired is not None
            try:
                await self._sync(self._desired)
            except (RuntimeError, TimeoutError):
                self.status = "retrying"
                logger.warning(
                    "Could not verify the Dagster code location. Retrying in %ds.",
                    backoff,
                )
                with suppress(TimeoutError):
                    await asyncio.wait_for(self._change.wait(), backoff)
                self._change.set()
                backoff = min(60, backoff * 2)
            else:
                backoff = 1
                if not self._change.is_set():
                    self.status = "ready"
