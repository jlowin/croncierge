"""Stable releases on the public npm registry."""

import asyncio
import re
from dataclasses import dataclass, field
from typing import Annotated, Literal
from urllib.parse import quote

from pydantic import AwareDatetime, BaseModel, Field, TypeAdapter

from ._http import PublicFeed, snapshot
from ._http import client as _client
from .feeds import Batch

NpmPackage = Annotated[
    str,
    Field(
        max_length=214,
        pattern=r"^(@[a-z0-9][a-z0-9._-]*/)?[a-z0-9][a-z0-9._-]*$",
        description="Lowercase public npm package name, optionally scoped. No version or URL.",
        examples=["typescript", "@modelcontextprotocol/sdk"],
    ),
]
package_name = TypeAdapter(NpmPackage)
_STABLE = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")


class NpmRelease(BaseModel):
    package: str
    version: str
    kind: Literal["major", "minor", "patch"]
    url: str
    published_at: AwareDatetime


class _Cursor(BaseModel):
    etag: str | None
    seen: set[str]


class _Index(BaseModel):
    name: str
    versions: dict[str, object] = Field(min_length=1)
    time: dict[str, AwareDatetime]


def _changes(
    package: str, previous: _Cursor | None, body: bytes, etag: str | None
) -> Batch:
    index = _Index.model_validate_json(body)
    if index.name != package:
        raise ValueError("npm returned a different package.")
    versions = {v for v in index.versions if _STABLE.fullmatch(v)}
    if not versions.issubset(index.time):
        raise ValueError("npm did not provide all publication times.")
    seen = previous.seen if previous else versions
    events = {}
    for version in sorted(versions - seen, key=lambda v: (index.time[v], v)):
        _, minor, patch = version.split(".")
        events[version] = NpmRelease(
            package=package,
            version=version,
            kind="patch" if patch != "0" else "minor" if minor != "0" else "major",
            url=f"https://www.npmjs.com/package/{package}/v/{version}",
            published_at=index.time[version],
        )
    return Batch(_Cursor(etag=etag, seen=seen | versions).model_dump_json(), events)


@dataclass(frozen=True)
class NpmReleases(PublicFeed):
    """Read publication times, including releases on older maintenance branches."""

    package: str = field(kw_only=True)

    @property
    def event_models(self):
        return {"npm.release": NpmRelease}

    async def poll(self, cursor: str | None) -> Batch | None:
        package = package_name.validate_python(self.package)
        previous = _Cursor.model_validate_json(cursor) if cursor is not None else None
        async with _client() as client:
            result = await snapshot(
                client,
                f"https://registry.npmjs.org/{quote(package, safe='@')}",
                previous.etag if previous else None,
                limit=16 * 1024 * 1024,
            )
        if result is None:
            return None
        return await asyncio.to_thread(_changes, package, previous, *result)
