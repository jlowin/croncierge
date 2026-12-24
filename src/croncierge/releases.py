"""One shared check of PyPI's Simple API for stable FastMCP releases."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

import httpx2
from packaging.utils import (
    InvalidSdistFilename,
    InvalidWheelFilename,
    parse_sdist_filename,
    parse_wheel_filename,
)
from packaging.version import Version
from pydantic import AwareDatetime, BaseModel, Field

from .feeds import Batch, Feed

RELEASE_EVENT = "fastmcp.released"
INDEX = "https://pypi.org/simple/fastmcp/"
ACCEPT = "application/vnd.pypi.simple.v1+json"


class Release(BaseModel):
    """FastMCP is available on PyPI. Choose major, minor (includes major), or all stable releases."""

    version: str
    kind: Literal["major", "minor", "patch"]
    url: str
    published_at: AwareDatetime

    def for_subscription(
        self, level: Literal["major", "minor", "all"] = "all"
    ) -> Release | None:
        if level == "all" or self.kind == "major" or level == self.kind:
            return self
        return None


class _Cursor(BaseModel):
    serial: int
    etag: str | None
    seen: set[str]


class _File(BaseModel):
    filename: str
    uploaded: AwareDatetime = Field(alias="upload-time")
    yanked: bool | str = False

    def version(self) -> str | None:
        if self.yanked is not False:
            return None
        try:
            if self.filename.endswith(".whl"):
                name, version, _, _ = parse_wheel_filename(self.filename)
            elif self.filename.endswith(".tar.gz"):
                name, version = parse_sdist_filename(self.filename)
            else:
                return None
        except (InvalidSdistFilename, InvalidWheelFilename):
            return None
        if (
            name != "fastmcp"
            or len(version.release) != 3
            or str(version) != version.base_version
            or version.epoch
        ):
            return None
        return str(version)


class _Meta(BaseModel):
    serial: int = Field(alias="_last-serial", ge=0, strict=True)


class _Index(BaseModel):
    name: Literal["fastmcp"]
    meta: _Meta
    files: list[_File] = Field(min_length=1)

    def available(self) -> dict[str, datetime]:
        """One entry per stable version, dated by its earliest eligible file."""
        versions: dict[str, datetime] = {}
        for artifact in self.files:
            if version := artifact.version():
                versions[version] = min(
                    versions.get(version, artifact.uploaded), artifact.uploaded
                )
        if not versions:
            raise ValueError("The FastMCP index contained no usable releases.")
        return versions


def _release(version: str, published_at: datetime) -> Release:
    _, minor, patch = version.split(".")
    return Release(
        version=version,
        kind="patch" if patch != "0" else "minor" if minor != "0" else "major",
        url=f"https://pypi.org/project/fastmcp/{version}/",
        published_at=published_at,
    )


async def poll_releases(cursor: str | None, client: httpx2.AsyncClient) -> Batch | None:
    """Use the project serial for freshness and version identity for deduplication."""
    previous = _Cursor.model_validate_json(cursor) if cursor is not None else None
    headers = {"Accept": ACCEPT}
    if previous and previous.etag:
        headers["If-None-Match"] = previous.etag
    response = await client.get(INDEX, headers=headers)
    if response.status_code == 304:
        return None
    response.raise_for_status()
    index = _Index.model_validate_json(response.content)
    if previous and index.meta.serial <= previous.serial:
        return None

    # A maintenance release can be new even when it sorts below the latest.
    available = index.available()
    seen = previous.seen if previous else set(available)
    next_cursor = _Cursor(
        serial=index.meta.serial,
        etag=response.headers.get("etag"),
        seen=seen.union(available),
    )
    return Batch(
        cursor=next_cursor.model_dump_json(),
        events={
            version: _release(version, instant)
            for version, instant in sorted(available.items(), key=lambda item: item[1])
            if version not in seen
        },
    )


def _client() -> httpx2.AsyncClient:
    return httpx2.AsyncClient(timeout=15, follow_redirects=False, trust_env=False)


async def latest_release() -> Release:
    """Read the highest stable version without reading or moving any feed cursor."""
    async with _client() as client:
        response = await client.get(INDEX, headers={"Accept": ACCEPT})
    response.raise_for_status()
    versions = _Index.model_validate_json(response.content).available()
    version = max(versions, key=Version)
    return _release(version, versions[version])


class FastMCPReleases(Feed):
    """Seed on first use, then report new stable releases from PyPI."""

    async def poll(self, cursor: str | None) -> Batch | None:
        async with _client() as client:
            return await poll_releases(cursor, client)


fastmcp_releases = FastMCPReleases(RELEASE_EVENT, every=300, model=Release)
