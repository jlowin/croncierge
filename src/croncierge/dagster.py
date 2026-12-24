"""Run a polling Feed in Dagster and publish its messages to a separate MCP server."""

import asyncio
import inspect
import math
import os
import re
from collections.abc import Callable
from urllib.parse import urlsplit

from fastmcp import Client
from pydantic import BaseModel

from .feeds import Feed
from .messages import Message

try:
    import dagster as dg
except ModuleNotFoundError as exc:
    if exc.name != "dagster":
        raise
    raise ImportError(
        "Install croncierge[dagster] on Python 3.11–3.14 to use croncierge.dagster."
    ) from None

LOCAL = "http://127.0.0.1:8765/mcp"


def publisher() -> Client:
    """Read operator settings at execution time. Never put a token in run config."""
    url = os.environ.get("CRONCIERGE_FEED_URL")
    token = os.environ.get("CRONCIERGE_FEED_TOKEN")
    if url is None and token is None:
        return Client(LOCAL)
    if not url or not token or not token.strip():
        raise ValueError("Set both CRONCIERGE_FEED_URL and CRONCIERGE_FEED_TOKEN.")
    target = urlsplit(url)
    # The local preview starts a private broker on a fresh port. Keep the
    # cleartext exception to its literal loopback address and exact MCP path.
    if target.port and url == f"http://127.0.0.1:{target.port}/mcp":
        return Client(url, auth=token)
    if (
        target.scheme != "https"
        or not target.hostname
        or target.username is not None
        or target.query
        or target.fragment
    ):
        raise ValueError("Use an HTTPS MCP URL without credentials, query or fragment.")
    return Client(url, auth=token)


async def publish(message: Message, *, client: Client | None = None) -> str:
    """Call the broker and return its publication ID for Dagster metadata."""
    broker = client if client is not None else publisher()
    async with broker:
        result = await broker.call_tool("publish", message.model_dump(mode="json"))
    receipt = result.structured_content or {}
    event_id = receipt.get("event_id")
    if (
        receipt.get("topic") != message.topic
        or not isinstance(event_id, str)
        or not event_id
    ):
        raise ValueError("Croncierge returned an invalid publication receipt.")
    return event_id


class _Publication(dg.Config):
    # Keep arbitrary nested JSON intact across Dagster's config boundary.
    payload: str


@dg.op(name="publish")
async def _publish(context: dg.OpExecutionContext, config: _Publication) -> str:
    message = Message.model_validate_json(config.payload)
    event_id = await publish(message)
    context.add_output_metadata({"event_id": event_id, "topic": message.topic})
    return event_id


@dg.job
def publish_message():
    """Publish one message so a failed item can be retried independently."""
    _publish()


def feed_sensor(
    feed: Feed,
    *,
    name: str | None = None,
    transform: Callable[[BaseModel], Message | None] | None = None,
) -> dg.SensorDefinition:
    """Use the feed's interval and Dagster's cursor to request one run per item.

    A typed feed needs an explicit projection to Message. Return None to skip
    an item. Only include fields safe for the run history and all subscribers.
    """
    if not isinstance(feed, Feed):
        raise TypeError("Dagster sensors require a polling Feed.")
    if feed.model is not Message and transform is None:
        raise TypeError("A typed feed needs a transform that returns a Message.")
    if inspect.iscoroutinefunction(transform):
        raise TypeError("The feed transform must be synchronous.")

    @dg.sensor(
        name=name or "watch_" + re.sub(r"[^a-zA-Z0-9_]", "_", feed.name),
        job=publish_message,
        minimum_interval_seconds=math.ceil(feed.every),
        description=(
            f"Check {feed.name} and publish one MCP message per new item. "
            "Open a run to inspect its publication receipt or retry a failed message."
        ),
    )
    def evaluate(context: dg.SensorEvaluationContext):
        batch = asyncio.run(feed.read(context.cursor))
        if batch is None:
            return dg.SkipReason(f"No changes in {feed.name}.")

        requests = []
        for key, payload in batch.events.items():
            message = transform(payload) if transform is not None else payload
            if message is None:
                continue
            if type(message) is not Message:
                raise TypeError("The feed transform must return a Message or None.")
            config = _Publication(payload=message.model_dump_json())
            requests.append(
                dg.RunRequest(
                    run_key=f"{feed.name}:{key}",
                    run_config=dg.RunConfig(ops={"publish": config}),
                    tags={
                        "croncierge/feed": feed.name,
                        "croncierge/topic": message.topic,
                    },
                )
            )
        if not requests:
            reason = (
                f"Saved the initial baseline for {feed.name}. Watching for new items."
                if context.cursor is None and not batch.events
                else f"Updated {feed.name}. No messages to publish."
            )
            return dg.SensorResult(
                cursor=batch.cursor, skip_reason=dg.SkipReason(reason)
            )
        return dg.SensorResult(cursor=batch.cursor, run_requests=requests)

    return evaluate
