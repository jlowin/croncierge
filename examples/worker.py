"""An agent that sets its own alarms, sleeps, and answers schedule.fired events."""

import asyncio
import json
import logging
import os
import sys
from collections.abc import Callable
from contextlib import aclosing, asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from fastmcp import Client
from fastmcp_events import EventsClientExtension, list_events, subscribe_events

from croncierge import EVENT, Fired, Schedule

logger = logging.getLogger(__name__)
NAMES = {"wake": "Wake-up call", "ping": "Ping", "handoff": "Handoff"}


async def hand_off(url: str, request: dict, report: Callable) -> Schedule:
    """Let a separate process set the alarm and exit, with no access to the inbox."""
    child = await asyncio.create_subprocess_exec(
        sys.executable,
        str(Path(__file__).with_name("caller.py")),
        url,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        start_new_session=True,
    )
    report(
        "caller",
        kind="handoff",
        pid=child.pid,
        tool="create_schedule",
        request=request,
    )
    try:
        output, _ = await child.communicate(json.dumps(request).encode())
    finally:
        if child.returncode is None:
            child.terminate()
            await child.wait()
    if child.returncode != 0:
        raise RuntimeError(
            f"The scheduling client exited with status {child.returncode}."
        )
    receipt = json.loads(output)
    saved = Schedule.model_validate(receipt["schedule"])
    report(
        "exit",
        kind="handoff",
        pid=child.pid,
        code=child.returncode,
        receipt=receipt,
    )
    return saved


class Agent:
    """Observe only this demo session, even on a server with other schedules."""

    def __init__(
        self, client: Client, sink: Client, url: str, directory: Path, report: Callable
    ):
        self.client = client
        self.sink = sink
        self.url = url
        self.directory = directory
        self.report = report
        self.topic = f"review/{uuid4().hex[:12]}"
        self.active: dict[str, Schedule] = {}
        self.ping_seconds = 5
        self.pings = 0
        self.lock = asyncio.Lock()
        self.delivered = asyncio.Event()
        self.disconnected = False

    async def _call(self, name: str, arguments: dict) -> dict:
        result = await self.client.call_tool(name, arguments)
        if result.structured_content is None:
            raise RuntimeError(f"{name} returned no structured content.")
        return result.structured_content

    async def create(self, kind: str, note: str, seconds: int):
        """Set an alarm. The receipt tells the agent which callback to expect."""
        if kind in self.active:
            raise Conflict("This schedule is already active.")
        repeating = kind == "ping"
        request = {
            "name": NAMES[kind],
            "topic": self.topic,
            "when": f"every {self.ping_seconds}s" if repeating else f"in {seconds}s",
            "note": note,
            "context": {"run_id": uuid4().hex},
        }
        if repeating:
            # A finite rule protects a persistent --url server if the demo is killed.
            duration = max(300, self.ping_seconds * 6)
            request["until"] = (
                datetime.now(UTC) + timedelta(seconds=duration)
            ).isoformat()
        if kind == "handoff":
            item = await hand_off(self.url, request, self.report)
        else:
            receipt = await self._call("create_schedule", request)
            item = Schedule.model_validate(receipt["schedule"])
            self.report(
                "scheduled",
                kind=kind,
                tool="create_schedule",
                request=request,
                receipt=receipt,
            )
        if (
            any(
                getattr(item, key) != request[key]
                for key in ("name", "topic", "context", "note")
            )
            or item.rule.recurring != repeating
        ):
            raise RuntimeError("The scheduler returned an unexpected receipt.")
        if kind == "handoff" and item.next_at <= datetime.now(UTC):
            await self.client.call_tool("cancel_schedule", {"schedule_id": item.id})
            raise RuntimeError(
                "The deadline passed before caller exit. Try a longer delay."
            )
        self.active[kind] = item
        if repeating:
            self.pings = 0
        elif kind == "wake":
            # The agent has nothing left to run. Only its subscription stays open.
            self.report(
                "asleep", kind=kind, schedule_id=item.id, until=item.next_at.isoformat()
            )

    async def change(self, kind: str, action: str, schedule_id: str):
        item = self.active.get(kind)
        if not item or item.id != schedule_id:
            raise Conflict("This schedule is no longer active.")
        params: dict = {"schedule_id": item.id}
        if action == "cancel":
            result = await self.client.call_tool("cancel_schedule", params)
            if not result.data:
                raise Conflict("The server already claimed or removed this schedule.")
            del self.active[kind]
            self.report(
                "cancelled",
                kind=kind,
                tool="cancel_schedule",
                request=params,
                schedule_id=item.id,
                result=result.data,
            )
            return
        if action == "snooze":
            params["snooze_until"] = (
                max(datetime.now(UTC), item.next_at) + timedelta(seconds=10)
            ).isoformat()
        elif action in ("pause", "resume"):
            params["paused"] = action == "pause"
        else:
            raise ValueError("Unknown schedule action.")
        receipt = await self._call("update_schedule", params)
        self.active[kind] = Schedule.model_validate(receipt["schedule"])
        self.report(
            "updated",
            kind=kind,
            action=action,
            tool="update_schedule",
            request=params,
            receipt=receipt,
        )

    async def inspect(self):
        """Ask the scheduler for its current view, scoped to this random topic."""
        params = {"topic": self.topic}
        result = await self._call("list_schedules", params)
        snapshot = {"request": params, "schedules": result["result"]}
        self.report("inspected", tool="list_schedules", **snapshot)
        return snapshot

    async def _deliver(self, event, received: datetime):
        callback = Fired.model_validate(event.data)
        kind = next(
            (k for k, s in self.active.items() if s.id == callback.schedule_id), None
        )
        if kind is None:
            self.report(
                "ignored", event_id=event.event_id, reason="No matching demo schedule."
            )
            return
        item = self.active[kind]
        expected = Fired.from_schedule(item)
        if (
            event.name != EVENT
            or event.event_id != expected.event_id
            or callback != expected
        ):
            self.report(
                "ignored",
                event_id=event.event_id,
                reason="Callback did not match the saved receipt.",
            )
            return
        if kind == "ping":
            self.pings += 1
        envelope = event.model_dump(mode="json", by_alias=True, exclude_none=True)
        self.report(
            "received",
            kind=kind,
            number=self.pings if kind == "ping" else 1,
            event=envelope,
            latency_ms=round((received - item.next_at).total_seconds() * 1000),
        )
        # The next deadline comes from the server, never a browser countdown.
        if item.rule.recurring:
            params = {"schedule_id": item.id, "topic": self.topic}
            listing = await self._call("list_schedules", params)
            schedules = listing["result"]
            if schedules:
                self.active[kind] = Schedule.model_validate(schedules[0])
            else:
                del self.active[kind]
            self.report(
                "next",
                kind=kind,
                tool="list_schedules",
                request=params,
                schedules=schedules,
            )
        else:
            del self.active[kind]
        result = await self.sink.call_tool("record_callback", {"event": envelope})
        path = self.directory / result.data
        if json.loads(path.read_text(encoding="utf-8")) != envelope:
            raise RuntimeError("The inbox file did not match the delivered event.")
        self.report(
            "saved",
            kind=kind,
            tool="record_callback",
            path=str(path),
            event_id=event.event_id,
            result=result.data,
        )
        self.delivered.set()

    async def close(self):
        """Cancel only this viewer's schedules while the MCP client is still open."""
        async with self.lock:
            for kind, item in list(self.active.items()):
                try:
                    async with asyncio.timeout(3):
                        await self.client.call_tool(
                            "cancel_schedule", {"schedule_id": item.id}
                        )
                except Exception:
                    logger.exception(
                        "Could not cancel demo schedule %s on shutdown.", item.id
                    )
                else:
                    del self.active[kind]

    async def listen(self, subscription):
        async with aclosing(aiter(subscription)) as stream:
            async for event in stream:
                received = datetime.now(UTC)
                async with self.lock:
                    await self._deliver(event, received)
        raise RuntimeError("The push stream closed.")


class Conflict(Exception):
    """The requested schedule changed before the button press reached us."""


@asynccontextmanager
async def connected(
    url: str, inbox: str, inbox_token: str, directory: Path, report: Callable
):
    """Keep one push stream open for every kind of schedule."""
    async with (
        Client(
            url,
            auth=os.getenv("CRONCIERGE_TOKEN"),
            extensions=[EventsClientExtension()],
        ) as client,
        Client(inbox, auth=inbox_token) as sink,
    ):
        events = await list_events(client)
        tools = [tool.name for tool in await sink.list_tools()]
        if not any(e.name == EVENT and "push" in e.delivery for e in events):
            raise RuntimeError(
                "The connected server did not offer schedule.fired over push."
            )
        if "record_callback" not in tools:
            raise RuntimeError("The review inbox did not offer record_callback.")
        report(
            "connected",
            pid=os.getpid(),
            scheduler=url,
            inbox=inbox,
            events=[
                e.model_dump(mode="json", by_alias=True, exclude_none=True)
                for e in events
            ],
            tools=tools,
        )
        agent = Agent(client, sink, url, directory, report)
        if any(tool.name == "get_account" for tool in await client.list_tools()):
            account = await agent._call("get_account", {})
            agent.ping_seconds = max(
                agent.ping_seconds, account["plan"]["minimum_seconds"]
            )
            report("account", tool="get_account", plan=account["plan"])
        subscription = subscribe_events(
            client, EVENT, {"topic": agent.topic}, delivery="push"
        )
        listener = asyncio.create_task(agent.listen(subscription))
        try:
            async with asyncio.timeout(25):
                while subscription.cursor is None:
                    if listener.done():
                        await listener
                    await asyncio.sleep(0.01)
            report(
                "listening",
                topic=agent.topic,
                cursor=subscription.cursor,
                delivery="push",
                event=EVENT,
            )

            def done(task):
                if not task.cancelled() and (error := task.exception()):
                    agent.disconnected = True
                    report("failed", reason=str(error) or type(error).__name__)
                    agent.delivered.set()

            listener.add_done_callback(done)
            yield agent
        finally:
            listener.cancel()
            # Listener failures were already reported via done() or during setup.
            await asyncio.gather(listener, return_exceptions=True)
            await agent.close()
