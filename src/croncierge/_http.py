"""Bound how long and how much a public feed can read in one check."""

import asyncio
import logging
import time
from email.utils import parsedate_to_datetime

import httpx2

from .feeds import Batch, Feed, FeedCheck

logger = logging.getLogger(__name__)


def _retry_delay(response: httpx2.Response, minimum: float) -> float:
    now = time.time()
    headers = response.headers
    if after := headers.get("Retry-After"):
        try:
            seconds = (
                int(after)
                if after.isdecimal()
                else parsedate_to_datetime(after).timestamp() - now
            )
            minimum = max(minimum, float(seconds))
        except (TypeError, ValueError, OverflowError, OSError):
            pass  # Use the configured interval for a malformed header.
    if headers.get("X-RateLimit-Remaining") == "0":
        reset = headers.get("X-RateLimit-Reset", "")
        if reset.isdecimal() and len(reset) <= 12:
            minimum = max(minimum, int(reset) - now)
    return minimum


class PublicFeed(Feed):
    """Keep server retries at the upstream cadence. External reads fail visibly."""

    async def _next_batch(
        self, cursor: str | None, *, check: FeedCheck | None = None
    ) -> Batch | None:
        while True:
            try:
                return await self.read(cursor)
            except (httpx2.HTTPError, TimeoutError, ValueError) as error:
                if check is not None:
                    check.status = "retrying"
                delay = self.every
                reason = type(error).__name__
                if isinstance(error, httpx2.HTTPStatusError):
                    delay = _retry_delay(error.response, delay)
                    reason = f"HTTP {error.response.status_code}"
                logger.warning(
                    "Feed %s failed (%s). Retrying in %.0fs.", self.name, reason, delay
                )
                await asyncio.sleep(delay)


def client() -> httpx2.AsyncClient:
    return httpx2.AsyncClient(timeout=15, follow_redirects=False, trust_env=False)


async def snapshot(
    client: httpx2.AsyncClient,
    url: str,
    etag: str | None,
    *,
    accept: str = "application/json",
    limit: int = 4 * 1024 * 1024,
) -> tuple[bytes, str | None] | None:
    headers = {"Accept": accept}
    if etag:
        headers["If-None-Match"] = etag
    async with (
        asyncio.timeout(30),
        client.stream("GET", url, headers=headers, follow_redirects=False) as response,
    ):
        if response.status_code == 304 and etag:
            return None
        response.raise_for_status()
        body = bytearray()
        async for chunk in response.aiter_bytes(65536):
            if len(body) + len(chunk) > limit:
                raise ValueError(f"Feed response exceeds {limit} bytes.")
            body.extend(chunk)
        return bytes(body), response.headers.get("etag")
