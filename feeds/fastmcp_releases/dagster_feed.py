"""Compare FastMCP versions on demand or watch PyPI for future releases."""

from importlib.metadata import version

import dagster as dg
from pydantic import BaseModel

from croncierge import Message
from croncierge.dagster import feed_sensor, publish
from croncierge.releases import Release, fastmcp_releases, latest_release

TOPIC = "fastmcp-releases"


def notice(item: BaseModel) -> Message:
    release = Release.model_validate(item)
    return Message(
        topic=TOPIC,
        message=f"FastMCP {release.version} is available on PyPI.",
        context={"version": release.version, "url": release.url},
    )


@dg.asset
async def fastmcp_release_report(
    context: dg.AssetExecutionContext,
) -> dg.MaterializeResult:
    """Compare this worker's FastMCP version with the latest stable release on PyPI.

    Click Materialize to send the comparison to the fastmcp-report topic.
    Match the event_id below with the event in the listener's terminal.
    """
    installed = version("fastmcp")
    latest = await latest_release()
    event_id = await publish(
        Message(
            topic="fastmcp-report",
            message=f"FastMCP {installed} is installed. The latest stable release is {latest.version}.",
            context={
                "installed": installed,
                "latest": latest.version,
                "url": latest.url,
                "run_id": context.run.run_id,
            },
        )
    )
    return dg.MaterializeResult(
        metadata={
            "installed": installed,
            "latest": latest.version,
            "release": dg.MetadataValue.url(latest.url),
            "event_id": event_id,
        }
    )


check_pypi = feed_sensor(fastmcp_releases, name="check_pypi", transform=notice)
defs = dg.Definitions(assets=[fastmcp_release_report], sensors=[check_pypi])
