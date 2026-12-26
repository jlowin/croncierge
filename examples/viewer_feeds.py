"""The viewer can watch only public, fixed-origin producers it creates."""

import asyncio
from contextlib import aclosing
from uuid import uuid4

from fastmcp.exceptions import ToolError
from fastmcp_events import subscribe_events
from pydantic import TypeAdapter

from croncierge import FEED_EVENT, FeedEvent
from croncierge.definitions import PUBLIC_TYPES
from croncierge.feed_provider import creation_tool_name
from croncierge.models import Topic
from croncierge.weather import RainConfig
from examples.worker import Conflict, Worker

_PUSH_TIMEOUT = 10

# Keep the browser out of custom, authenticated and arbitrary-URL feeds.
TARGETS = {
    "pypi": ("package",),
    "github": ("repository",),
    "npm": ("package",),
    "incidents": ("service",),
    "earthquake": ("min_magnitude",),
    "rain": ("latitude", "longitude", "day", "threshold"),
}


class Watches:
    def __init__(self, worker: Worker, *, external: bool, notify=None):
        self.worker = worker
        self.external = external
        self.notify = notify
        self.checks: dict[str, dict] = {}
        self.probes: dict[str, asyncio.Task] = {}
        self.forms: dict[str, dict] = {}
        self.receipts: dict[str, dict] = {}
        self.listeners: dict[str, asyncio.Task] = {}
        self.ready: set[str] = set()

    async def discover(self):
        tools = {t.name: t.input_schema for t in await self.worker.client.list_tools()}
        for kind, targets in TARGETS.items():
            schema = tools.get(creation_tool_name(kind))
            if not schema:
                continue
            properties = schema.get("properties", {})
            if set(properties) != {
                *targets,
                "every",
                "name",
                "inbox",
                "retention",
                "preview",
            }:
                continue
            fields = {k: properties[k] for k in (*targets, "every")}
            if kind == "incidents" and not fields["service"].get("enum"):
                continue
            if all(
                t in schema.get("required", []) or "default" in fields[t]
                for t in targets
            ):
                self.forms[kind] = {"targets": targets, "fields": fields}

    def snapshot(self):
        return [
            {
                "id": key,
                "name": item["name"],
                "config": item["config"],
                "listening": key in self.ready,
                "check": self.checks.get(key, {"status": "pending"}),
            }
            for key, item in self.receipts.items()
        ]

    async def add(self, data: dict):
        if len(self.receipts) >= 8:
            raise Conflict("Stop a feed before adding another.")
        kind = data.get("type")
        if (
            set(data) != {"name", "type", "config", "inbox"}
            or not isinstance(kind, str)
            or kind not in self.forms
            or type(data["inbox"]) is not bool
        ):
            raise ValueError("Choose an available public feed and supply its settings.")
        name = TypeAdapter(Topic).validate_python(data["name"])
        if name in self.worker.names.values():
            raise ValueError("Choose a name outside the demo clocks.")
        # Validate locally as well as at the server, even with --url.
        model = RainConfig if kind == "rain" else PUBLIC_TYPES[kind]
        settings = model.model_validate(data["config"])
        config = settings.model_dump(mode="json")
        expected = {**data, "config": config}
        tool = creation_tool_name(kind)
        params = {"name": name, "inbox": data["inbox"], **config}
        # Preview resolves the exact event types without starting the producer.
        preview = await self.worker._call(tool, {**params, "preview": True})
        if (
            preview.get("preview") is not True
            or not preview.get("events")
            or preview.get("publishable") is not False
            or any(preview.get(k) != v for k, v in expected.items())
        ):
            raise Conflict("Unexpected feed preview. Check the server before retrying.")
        arguments = {"feeds": [name], "types": list(preview["events"])}
        subscription = subscribe_events(
            self.worker.client, FEED_EVENT, arguments, delivery="push"
        )
        key = uuid4().hex
        accepted = asyncio.Event()
        task = asyncio.create_task(self._listen(key, subscription, accepted))
        try:
            # The server sends a cursor when the stream opens, before any
            # events. Don't create a feed if that handshake fails.
            try:
                async with asyncio.timeout(_PUSH_TIMEOUT):
                    while subscription.cursor is None and not task.done():
                        await asyncio.wait({task}, timeout=0.01)
            except TimeoutError:
                raise Conflict("The push subscription did not open in time.") from None
            if task.done():
                await task
            cursor = subscription.cursor
            receipt = await self.worker._call(tool, params)
            if task.done():
                await task
            if (
                receipt.get("preview") is not False
                or receipt.get("events") != preview["events"]
                or receipt.get("publishable") is not False
                or any(receipt.get(k) != v for k, v in expected.items())
            ):
                raise Conflict(
                    "Unexpected feed receipt. Check the server before retrying."
                )
        except BaseException:
            # Includes cancellation of the request while waiting for a receipt.
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            raise

        self.receipts[key] = receipt
        self.ready.add(key)
        self.listeners[key] = task
        accepted.set()
        self.probes[key] = asyncio.create_task(self._first_check(key))
        self.worker.report(
            "created",
            tool=tool,
            request=params,
            receipt=receipt,
            cursor=cursor,
            listening=True,
        )
        return receipt

    async def _first_check(self, key):
        # Check server metadata briefly. Events only arrive over the push stream.
        for delay in (0, 0.5, 2, 5):
            await asyncio.sleep(delay)
            if self.worker.disconnected or key not in self.ready:
                return
            await self.refresh({"id": key})
            if self.checks[key]["status"] != "pending":
                return

    def _owned(self, data):
        key = data.get("id")
        if set(data) != {"id"} or not isinstance(key, str) or key not in self.receipts:
            raise Conflict("This viewer is not watching that feed.")
        return key

    async def refresh(self, data):
        key = self._owned(data)
        try:
            async with asyncio.timeout(4):
                matches = await self._matches(key)
        except Exception:  # noqa: BLE001 - failed metadata reads never trigger a deletion
            self.checks[key] = {"status": "unavailable"}
        else:
            if not matches:
                self.checks[key] = {"status": "changed"}
                self.ready.discard(key)
                self.listeners[key].cancel()
                await asyncio.gather(self.listeners[key], return_exceptions=True)
        if self.notify:
            self.notify()

    async def _matches(self, key):
        receipt = self.receipts[key]
        current = await self.worker._call("get_feed", {"name": receipt["name"]})
        matches = all(
            current[k] == receipt[k]
            for k in (
                "name",
                "type",
                "config",
                "inbox",
                "publishable",
                "events",
                "retention",
                "status",
            )
        )

        if matches:
            self.checks[key] = current.get("check") or {"status": "pending"}
        return matches

    async def _listen(self, key, subscription, accepted):
        try:
            async with aclosing(aiter(subscription)) as stream:
                async for event in stream:
                    # Hold an early match until the viewer owns this feed.
                    await accepted.wait()
                    receipt = self.receipts[key]
                    data = FeedEvent.model_validate(event.data)
                    if (
                        event.name != FEED_EVENT
                        or data.feed != receipt["name"]
                        or data.source is not None
                        or data.type not in receipt["events"]
                        or not await self._matches(key)
                    ):
                        raise Conflict("The feed changed.")
                    self.worker.report(
                        "observed",
                        event=event.model_dump(
                            mode="json", by_alias=True, exclude_none=True
                        ),
                    )
            raise Conflict("The event stream closed.")
        except Exception as exc:
            if not accepted.is_set():
                raise Conflict(
                    "The push subscription closed before setup finished."
                ) from exc
            self.ready.discard(key)
            name = self.receipts[key]["name"]
            self.worker.report("failed", reason=f"Stopped listening to {name}. {exc}")

    async def stop(self, data):
        key = self._owned(data)
        receipt = self.receipts[key]
        params = {"name": receipt["name"]}
        if not self.external:
            try:
                matches = await self._matches(key)
            except ToolError:
                # The feed may already be gone. Drop only this viewer's watch.
                matches = False
            if not matches:
                await self._cancel(key)
                self.worker.report("unwatched", name=receipt["name"], removed=False)
                raise Conflict(
                    "Stopped listening. The feed changed or could not be verified, so the viewer did not delete it."
                )
            result = await self.worker.client.call_tool("delete_feed", params)
            if not result.data:
                raise Conflict("The feed was not removed.")
        await self._cancel(key)
        self.worker.report("unwatched", name=receipt["name"], removed=not self.external)

    async def _cancel(self, key):
        self.ready.discard(key)
        tasks = [self.listeners.pop(key)]
        if probe := self.probes.pop(key, None):
            tasks.append(probe)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.checks.pop(key, None)
        del self.receipts[key]

    async def close(self):
        # The private server exits with the viewer. External servers own their feeds.
        for key in list(self.receipts):
            await self._cancel(key)
