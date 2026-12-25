"""The viewer can watch only public, fixed-origin producers it creates."""

import asyncio
from contextlib import aclosing
from uuid import uuid4

from fastmcp_events import subscribe_events
from pydantic import TypeAdapter

from croncierge import FEED_EVENT, FeedEvent
from croncierge.definitions import PUBLIC_TYPES
from croncierge.models import Topic
from examples.worker import Conflict, Worker

# Keep the browser out of custom, authenticated and arbitrary-URL feeds.
TARGETS = {
    "pypi": "package",
    "github": "repository",
    "npm": "package",
    "incidents": "service",
    "earthquake": "min_magnitude",
}


class Watches:
    def __init__(self, worker: Worker, *, external: bool):
        self.worker = worker
        self.external = external
        self.forms: dict[str, dict] = {}
        self.receipts: dict[str, dict] = {}
        self.listeners: dict[str, asyncio.Task] = {}
        self.ready: set[str] = set()

    async def discover(self):
        listing = await self.worker._call("list_feed_types", {})
        for form in listing["result"]:
            kind = form["type"]
            if kind not in TARGETS or form["publishable"]:
                continue
            schema = form["config_schema"]
            target = TARGETS[kind]
            fields = schema["properties"]
            if set(fields) != {target, "every"}:
                continue
            if kind == "incidents" and not fields[target].get("enum"):
                continue
            if target in schema.get("required", []) or "default" in fields[target]:
                self.forms[kind] = {"target": target, "fields": fields}

    def snapshot(self):
        return [
            {
                "id": key,
                "name": item["name"],
                "config": item["config"],
                "listening": key in self.ready,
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
        settings = PUBLIC_TYPES[kind].model_validate(data["config"])
        params = {**data, "config": settings.model_dump(mode="json")}
        receipt = await self.worker._call("create_feed", params)
        if (
            any(receipt.get(k) != v for k, v in params.items())
            or receipt.get("publishable") is not False
        ):
            raise Conflict("Unexpected feed receipt. Check the server before retrying.")
        key = uuid4().hex
        self.receipts[key] = receipt
        arguments = {"feeds": [name], "types": list(receipt["events"])}
        subscription = subscribe_events(
            self.worker.client, FEED_EVENT, arguments, delivery="push"
        )
        task = asyncio.create_task(self._listen(key, subscription))
        self.listeners[key] = task
        # A running task is not evidence of a subscription. Wait for the
        # server's initial cursor, even if the source has no changes to send.
        try:
            async with asyncio.timeout(10):
                while subscription.cursor is None and not task.done():
                    await asyncio.sleep(0.01)
        except TimeoutError:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            self.worker.report("failed", reason=f"Subscription timed out for {name}.")
        if not task.done():
            self.ready.add(key)
        self.worker.report(
            "created",
            tool="create_feed",
            request=params,
            receipt=receipt,
            cursor=subscription.cursor,
            listening=key in self.ready,
        )
        return receipt

    async def _matches(self, receipt):
        current = await self.worker._call("get_feed", {"name": receipt["name"]})
        return all(
            current[k] == receipt[k]
            for k in ("name", "type", "config", "inbox", "publishable", "events")
        )

    async def _listen(self, key, subscription):
        receipt = self.receipts[key]
        name = receipt["name"]
        try:
            async with aclosing(aiter(subscription)) as stream:
                async for event in stream:
                    data = FeedEvent.model_validate(event.data)
                    if (
                        event.name != FEED_EVENT
                        or data.feed != name
                        or data.source is not None
                        or data.type not in receipt["events"]
                        or not await self._matches(receipt)
                    ):
                        raise Conflict("The feed changed.")
                    self.worker.report(
                        "observed",
                        event=event.model_dump(
                            mode="json", by_alias=True, exclude_none=True
                        ),
                    )
            raise Conflict("The event stream closed.")
        except Exception as exc:  # noqa: BLE001 - isolate each watch from the clock worker
            self.ready.discard(key)
            self.worker.report("failed", reason=f"Stopped listening to {name}. {exc}")

    async def stop(self, data):
        key = data.get("id")
        if set(data) != {"id"} or not isinstance(key, str) or key not in self.receipts:
            raise Conflict("This viewer is not watching that feed.")
        receipt = self.receipts[key]
        params = {"name": receipt["name"]}
        if not self.external:
            if not await self._matches(receipt):
                raise Conflict("The feed changed. It was left untouched.")
            result = await self.worker.client.call_tool("delete_feed", params)
            if not result.data:
                raise Conflict("The feed was not removed.")
        await self._cancel(key)
        self.worker.report("unwatched", name=receipt["name"], removed=not self.external)

    async def _cancel(self, key):
        self.ready.discard(key)
        task = self.listeners.pop(key)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        del self.receipts[key]

    async def close(self):
        # The private server exits with the viewer. External servers own their feeds.
        for key in list(self.receipts):
            await self._cancel(key)
