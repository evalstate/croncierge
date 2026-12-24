"""Let Dagster watch PyPI and publish each new FastMCP version over MCP."""

import dagster as dg  # ty: ignore[import-not-found]
from pydantic import BaseModel

from croncierge import Message
from croncierge.dagster import feed_sensor
from croncierge.releases import Release, fastmcp_releases

TOPIC = "fastmcp-releases"


def notice(item: BaseModel) -> Message:
    release = Release.model_validate(item)
    return Message(
        topic=TOPIC,
        message=f"FastMCP {release.version} is available on PyPI.",
        context={"version": release.version, "url": release.url},
    )


check_pypi = feed_sensor(fastmcp_releases, name="check_pypi", transform=notice)
defs = dg.Definitions(sensors=[check_pypi])
