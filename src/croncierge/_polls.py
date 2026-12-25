"""Local notification for an independently committed poll batch."""

import asyncio
import logging
from collections.abc import Callable
from pathlib import Path

from .sqlite import SQLiteStore

logger = logging.getLogger(__name__)


def marker(store: SQLiteStore) -> Path:
    path = store.path.resolve()
    return path.with_name(path.name + ".wake")


async def watch_polls(store: SQLiteStore, notify: Callable[[], None]) -> None:
    """The marker is a hint. Also reconcile after a writer crash or missed wake."""
    from watchfiles import awatch

    path = marker(store)
    head = None
    stamp = None
    deadline = 0.0

    async def reconcile() -> None:
        nonlocal head
        newest = await asyncio.to_thread(store.head)
        if newest != head:
            notify()
            head = newest

    while True:
        try:
            await reconcile()
            path.touch(mode=0o600)
            async for _ in awatch(
                path.parent,
                watch_filter=lambda _, changed: Path(changed) == path,
                debounce=100,
                recursive=False,
                rust_timeout=2000,
                yield_on_timeout=True,
            ):
                # File watches may be silent in containers or on non-native
                # filesystems. Only open SQLite on a change or a slow fallback.
                current = path.stat().st_mtime_ns
                now = asyncio.get_running_loop().time()
                if current != stamp or now >= deadline:
                    await reconcile()
                    stamp, deadline = current, now + 30
        except Exception:
            logger.exception("Cannot watch sensor updates. Retrying.")
            await asyncio.sleep(2)
