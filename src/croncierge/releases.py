"""Stable releases from PyPI's Simple API, including the FastMCP event."""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Literal

import httpx2
from packaging.utils import (
    InvalidSdistFilename,
    InvalidWheelFilename,
    canonicalize_name,
    parse_sdist_filename,
    parse_wheel_filename,
)
from packaging.version import Version
from pydantic import AwareDatetime, BaseModel, Field

from ._http import PublicFeed, snapshot
from ._http import client as _client
from .feeds import Batch, NamedEvent


class Release(BaseModel):
    """A new stable release is available on PyPI."""

    version: str
    kind: Literal["major", "minor", "patch"]
    url: str
    published_at: AwareDatetime


class PackageRelease(Release):
    """A new stable package version on PyPI."""

    project: str


class _Cursor(BaseModel):
    serial: int
    etag: str | None
    seen: set[str]
    all_lengths: bool = False


class _File(BaseModel):
    filename: str
    uploaded: AwareDatetime = Field(alias="upload-time")
    yanked: bool | str = False

    def version(self, project: str) -> Version | None:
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
        return version if name == project else None


class _Meta(BaseModel):
    serial: int = Field(alias="_last-serial", ge=0, strict=True)


class _Index(BaseModel):
    name: str
    meta: _Meta
    files: list[_File] = Field(min_length=1)


def _release(project: str, version: str, published_at: datetime) -> Release:
    parts = Version(version).release
    return Release(
        version=version,
        kind="patch" if any(parts[2:]) else "minor" if any(parts[1:2]) else "major",
        url=f"https://pypi.org/project/{project}/{version}/",
        published_at=published_at,
    )


async def poll_releases(
    cursor: str | None, client: httpx2.AsyncClient, *, project: str = "fastmcp"
) -> Batch | None:
    """Use the project serial for freshness and version identity for deduplication."""
    previous = _Cursor.model_validate_json(cursor) if cursor is not None else None
    project = canonicalize_name(project, validate=True)
    result = await snapshot(
        client,
        f"https://pypi.org/simple/{project}/",
        previous.etag if previous else None,
        accept="application/vnd.pypi.simple.v1+json",
        limit=8 * 1024 * 1024,
    )
    if result is None:
        return None
    # Some projects have thousands of wheels. Keep parsing off the timer loop.
    return await asyncio.to_thread(_parse_index, project, previous, *result)


def _parse_index(
    project: str, previous: _Cursor | None, body: bytes, etag: str | None
) -> Batch | None:
    index = _Index.model_validate_json(body)
    if canonicalize_name(index.name) != project:
        raise ValueError("PyPI returned a different project.")
    if previous and index.meta.serial <= previous.serial:
        return None

    # A release can have several artifacts. A maintenance version on an older
    # branch is still new, even when its version sorts below the current one.
    available: dict[str, datetime] = {}
    has_prerelease = False
    for artifact in index.files:
        parsed = artifact.version(project)
        if parsed is None:
            continue
        if parsed.is_prerelease:
            has_prerelease = True
            continue
        version = str(parsed)
        if version == parsed.base_version:
            available[version] = min(
                available.get(version, artifact.uploaded), artifact.uploaded
            )
    # A new project can have only prereleases. Record that baseline so its
    # first stable release is a change. Never erase an existing stable history.
    if not available and (not has_prerelease or (previous and previous.seen)):
        raise ValueError(f"The {project} index contained no usable releases.")

    seen = previous.seen if previous else set(available)
    if previous and not previous.all_lengths:
        # Legacy cursors indexed only x.y.z without epochs. Seed newly covered
        # versions at upgrade, while still delivering changes in the old format.
        seen.update(v for v in available if v.count(".") != 2 or "!" in v)
    next_cursor = _Cursor(
        serial=index.meta.serial,
        etag=etag,
        seen=seen.union(available),
        all_lengths=True,
    )
    return Batch(
        cursor=next_cursor.model_dump_json(),
        events={
            version: _release(project, version, instant)
            for version, instant in sorted(available.items(), key=lambda item: item[1])
            if version not in seen
        },
    )


class FastMCPReleases(PublicFeed):
    """Seed on first use, then report new stable releases from PyPI."""

    @property
    def event_models(self):
        return {"pypi.release": PackageRelease}

    def named_event(self, item: BaseModel | NamedEvent) -> NamedEvent:
        if type(item) is Release:
            item = PackageRelease(project="fastmcp", **item.model_dump())
        return super().named_event(item)

    async def poll(self, cursor: str | None) -> Batch | None:
        async with _client() as client:
            return await poll_releases(cursor, client)


fastmcp_releases = FastMCPReleases("fastmcp", every=300, model=Release)
