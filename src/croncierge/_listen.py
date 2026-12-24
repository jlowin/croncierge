"""A command-line MCP client for inspecting live events."""

import argparse
import asyncio
import json
import os
import sys
from contextlib import aclosing
from urllib.parse import urlsplit

from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp_events import EventsClientExtension, subscribe_events
from pydantic import TypeAdapter, ValidationError

from .events import FEED_EVENT, Filters


def run(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    try:
        url = urlsplit(args.url)
        local = url.hostname in {"127.0.0.1", "localhost", "::1"}
        if (
            not url.hostname
            or url.username is not None
            or url.query
            or url.fragment
            or not (url.scheme == "https" or (local and url.scheme == "http"))
        ):
            raise ValueError
    except ValueError:
        parser.error(
            "Use an HTTPS or loopback HTTP server URL without credentials or query parameters."
        )
    filters = {
        key: value
        for key, value in (
            ("feeds", args.feeds),
            ("types", args.type),
            ("kinds", args.kind),
        )
        if value
    }
    if bool(filters) == args.all:
        parser.error("Choose feed names, --type or --kind, or use --all by itself.")
    try:
        for values in filters.values():
            TypeAdapter(Filters).validate_python(values)
    except ValidationError:
        parser.error(
            "Use up to 100 valid names per filter, for example 'reviews' or 'status/github'."
        )
    try:
        asyncio.run(_listen(args.url, filters or {"all": True}, args.once))
    except KeyboardInterrupt:
        pass
    except Exception as exc:  # noqa: BLE001 - never print raw server errors or credentials
        parser.exit(
            1,
            f"Cannot listen for {FEED_EVENT} ({type(exc).__name__}). "
            "Check the running server, its MCP URL, and CRONCIERGE_TOKEN if required.\n",
        )


async def _listen(url: str, filters: dict, once: bool) -> None:
    transport = StreamableHttpTransport(url, auth=os.getenv("CRONCIERGE_TOKEN"))
    async with Client(transport, extensions=[EventsClientExtension()]) as client:
        subscription = subscribe_events(client, FEED_EVENT, filters, delivery="push")

        async def receive() -> None:
            async with aclosing(aiter(subscription)) as stream:
                async for event in stream:
                    envelope = event.model_dump(
                        mode="json", by_alias=True, exclude_none=True
                    )
                    print(
                        json.dumps(envelope, indent=2 if sys.stdout.isatty() else None),
                        flush=True,
                    )
                    if once:
                        return

        async with asyncio.TaskGroup() as tasks:
            listener = tasks.create_task(receive())
            # FastMCP sets the cursor on the stream's activation frame. Checking
            # local state here avoids a race with an immediate first publication.
            async with asyncio.timeout(30):
                while subscription.cursor is None and not listener.done():
                    await asyncio.sleep(0.01)
            if subscription.cursor is not None:
                print(
                    f"Listening for {FEED_EVENT} over MCP push {json.dumps(filters)}",
                    file=sys.stderr,
                    flush=True,
                )
