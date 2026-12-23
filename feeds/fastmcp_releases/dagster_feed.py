"""Use Dagster to check PyPI and a regular MCP client to publish each release."""

import asyncio
import os
from urllib.parse import urlsplit

import dagster as dg  # ty: ignore[import-not-found]
from fastmcp import Client

from croncierge.releases import Release, fastmcp_releases

LOCAL = "http://127.0.0.1:8765/mcp"
TOPIC = "fastmcp-releases"


def publisher() -> Client:
    """Read operator settings at execution time. Never put a token in run config."""
    url = os.environ.get("CRONCIERGE_FEED_URL")
    token = os.environ.get("CRONCIERGE_FEED_TOKEN")
    if url is None and token is None:
        return Client(LOCAL)
    if not url or not token or not token.strip():
        raise ValueError("Set both CRONCIERGE_FEED_URL and CRONCIERGE_FEED_TOKEN.")
    target = urlsplit(url)
    if (
        target.scheme != "https"
        or not target.hostname
        or target.username is not None
        or target.query
        or target.fragment
    ):
        raise ValueError("Use an HTTPS MCP URL without credentials, query or fragment.")
    return Client(url, auth=token)


class Notice(dg.Config):
    version: str
    url: str


@dg.op
async def publish_release(context: dg.OpExecutionContext, config: Notice) -> str:
    async with publisher() as client:
        result = await client.call_tool(
            "publish",
            {
                "topic": TOPIC,
                "message": f"FastMCP {config.version} is available on PyPI.",
                "context": {"version": config.version, "url": config.url},
            },
        )
    receipt = result.structured_content or {}
    event_id = receipt.get("event_id")
    if receipt.get("topic") != TOPIC or not isinstance(event_id, str) or not event_id:
        raise ValueError("Croncierge returned an invalid publication receipt.")
    context.add_output_metadata({"event_id": event_id, "version": config.version})
    return event_id


@dg.job
def announce_release():
    publish_release()


@dg.sensor(job=announce_release, minimum_interval_seconds=int(fastmcp_releases.every))
def check_pypi(context: dg.SensorEvaluationContext):
    batch = asyncio.run(fastmcp_releases.poll(context.cursor))
    if batch is None:
        return dg.SkipReason("No changes on PyPI.")

    requests = []
    for key, payload in batch.events.items():
        release = Release.model_validate(payload)
        config = Notice(version=release.version, url=release.url)
        requests.append(
            dg.RunRequest(
                run_key=f"{fastmcp_releases.name}:{key}",
                run_config=dg.RunConfig(ops={"publish_release": config}),
            )
        )
    return dg.SensorResult(cursor=batch.cursor, run_requests=requests)


defs = dg.Definitions(jobs=[announce_release], sensors=[check_pypi])
