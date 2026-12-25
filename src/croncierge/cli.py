"""Run a local event broker. Use HTTP for a lifetime independent of the caller."""

import argparse
import os
import shutil
import subprocess
import sys
from contextlib import suppress
from pathlib import Path

from fastmcp.server.auth.providers.jwt import StaticTokenVerifier

from . import _listen
from .catalog import available_feeds, get_feed, resolve_source
from .server import Croncierge
from .web_feeds import web_feed_types
from .webhooks import AllowedWebhooks, encrypted_store

MINT = "mint@4.3.204"


def _dev(parser: argparse.ArgumentParser, target: str, flags: list[str]) -> None:
    """Use the developer checkout even when invoked from a subdirectory."""
    root = Path(__file__).resolve().parents[2]
    if not (root / "src/croncierge/cli.py").is_file():
        root = Path.cwd()
    if not (root / "src/croncierge/cli.py").is_file():
        parser.error(
            "Developer commands need a Croncierge checkout. Clone "
            "https://github.com/jlowin/croncierge and run uv run croncierge dev "
            f"{target} there."
        )
    env = None
    if target == "docs":
        env = {k: v for k, v in os.environ.items() if not k.startswith("CRONCIERGE_")}
        directory = root / "docs"
        if not (directory / "docs.json").is_file():
            parser.error(
                f"Missing Mintlify configuration at {directory / 'docs.json'}."
            )
        npx = shutil.which("npx")
        if not npx:
            parser.error("Install Node.js 22.20 or newer with npm to preview the docs.")
        command = [npx, "--yes", MINT, "dev", "--no-telemetry", *flags]
    else:
        directory = root
        if not (root / "demo.py").is_file():
            parser.error(f"Missing demo.py in {root}.")
        command = [sys.executable, str(root / "demo.py"), *flags]
        if os.name == "posix":
            # A subprocess.run wrapper kills its child shortly after Ctrl+C.
            # Give the demo ownership of the signal and time for MCP cleanup.
            os.chdir(directory)
            os.execv(sys.executable, command)
    try:
        result = subprocess.run(command, cwd=directory, env=env, check=False)
    except KeyboardInterrupt:
        return
    if result.returncode:
        raise SystemExit(result.returncode)


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="croncierge",
        description="Run Croncierge at http://127.0.0.1:8765/mcp for callbacks, messages and public feeds.",
        epilog="Connect your agent to the running server. In a second terminal, try 'croncierge listen reviews' to see events from the reviews feed.",
        allow_abbrev=False,
    )
    commands = parser.add_subparsers(
        dest="command", title="commands", metavar="[command]"
    )
    commands.add_parser(
        "feeds", help="Browse public source examples and fixed IDs offline"
    )
    listen = commands.add_parser(
        "listen",
        help="Subscribe to a running server and print events",
        description="Open an MCP push subscription. A new stream starts now. Redirect stdout for one JSON event per line.",
        allow_abbrev=False,
    )
    listen.add_argument(
        "feeds", nargs="*", metavar="FEED", help="One or more feed names"
    )
    listen.add_argument(
        "--type",
        action="append",
        help="Event type, e.g. clock.fired. Repeat to add more.",
    )
    listen.add_argument(
        "--kind", action="append", help="Match payload.kind. Repeat to add more."
    )
    listen.add_argument("--all", action="store_true", help="Subscribe to every feed")
    listen.add_argument("--once", action="store_true", help="Exit after one event")
    listen.add_argument(
        "--url",
        default="http://127.0.0.1:8765/mcp",
        help="Trusted server URL (default: %(default)s). Sends CRONCIERGE_TOKEN when set.",
    )
    dev = commands.add_parser(
        "dev",
        help="Launch the developer documentation or interactive demo",
        description="Preview the Mintlify docs or launch the live MCP demo from a checkout.",
        epilog="Extra arguments go to the selected command. Use --no-open to print its URL.",
    )
    dev.add_argument(
        "target",
        choices=("docs", "demo"),
        help="docs opens Mintlify, demo opens the live viewer",
    )
    dev.add_argument("flags", nargs=argparse.REMAINDER, help=argparse.SUPPRESS)
    parser.add_argument(
        "--db",
        default="~/.croncierge/schedules.db",
        help="SQLite broker database (default: %(default)s)",
    )
    parser.add_argument(
        "--stdio", action="store_true", help="Run as a child of one MCP host"
    )
    parser.add_argument(
        "--host", default="127.0.0.1", help="Bind address (default: %(default)s)"
    )
    parser.add_argument(
        "--port", type=int, default=8765, help="HTTP port (default: %(default)s)"
    )
    parser.add_argument(
        "--webhook-origin", action="append", help="Allow an exact HTTPS callback origin"
    )
    parser.add_argument(
        "--feed",
        action="append",
        default=[],
        metavar="ID",
        help="Enable pypi/<package>, npm/<package>, github/<owner>/<repo> or a fixed ID. Repeat to enable more.",
    )
    parser.add_argument(
        "--allow-feed-origin",
        action="append",
        metavar="HTTPS_ORIGIN",
        help="Allow uptime, json, articles and statuspage feeds on this exact public HTTPS origin. Repeat to allow more. Local scheduler only.",
    )
    parser.add_argument(
        "--no-catalog",
        action="store_true",
        help="Disable client-configured catalog feeds. Explicit --feed and --allow-feed-origin still work.",
    )
    parser.add_argument(
        "--scheduler",
        choices=("local", "dagster"),
        default="local",
        help="Drive periodic feeds locally or from the croncierge.dagster sensor sharing this SQLite database.",
    )
    args = parser.parse_args()
    if args.command == "listen":
        _listen.run(listen, args)
        return
    if args.command == "feeds":
        print(
            "Use pypi/<package>, npm/<package> or github/<owner>/<repo> for public releases."
        )
        print("Examples and fixed sources (default intervals):")
        for info in available_feeds():
            print(f"{info.id:<37} {info.every_seconds / 60:>2g}m  {info.description}")
        return
    if args.command == "dev":
        _dev(dev, args.target, args.flags)
        return
    web_types = ()
    if args.allow_feed_origin:
        if args.scheduler == "dagster":
            parser.error(
                "For --allow-feed-origin with Dagster, use Python and pass the same "
                "feed_types=web_feed_types(origins=[...]) to Croncierge and feed_sensor."
            )
        try:
            web_types = web_feed_types(origins=args.allow_feed_origin)
        except ValueError as exc:
            parser.error(f"argument --allow-feed-origin: {exc}")
    token = os.environ.get("CRONCIERGE_TOKEN")
    if args.stdio and (token or args.webhook_origin):
        parser.error("Use HTTP for bearer auth and webhook subscriptions.")
    if not token and (
        args.webhook_origin or args.host not in ("127.0.0.1", "localhost", "::1")
    ):
        parser.error(
            "Set CRONCIERGE_TOKEN before enabling webhooks or an external bind."
        )
    auth = (
        StaticTokenVerifier(
            tokens={
                token: {
                    "client_id": "owner",
                    "scopes": ["schedule"],
                    "sub": "owner",
                }
            }
        )
        if token
        else None
    )
    hooks = None
    if args.webhook_origin:
        key = os.environ.get("CRONCIERGE_WEBHOOK_KEY")
        if not key:
            parser.error(
                "Set CRONCIERGE_WEBHOOK_KEY to a persistent Fernet key for webhook leases."
            )
        path = Path(args.db).expanduser()
        directory = path.with_name(path.name + ".webhooks")
        hooks = AllowedWebhooks(
            args.webhook_origin, store=encrypted_store(directory, key)
        )
    try:
        feeds = [get_feed(name) for name in args.feed]
        if len({resolve_source(feed.name).key for feed in feeds}) != len(feeds):
            parser.error("Pass each --feed ID only once.")
    except ValueError as exc:
        parser.error(f"argument --feed: invalid choice. {exc}")
    server = Croncierge(
        args.db,
        auth=auth,
        webhooks=hooks,
        feeds=feeds,
        feed_types=web_types,
        catalog=not args.no_catalog,
        scheduler=args.scheduler,
    )
    with suppress(KeyboardInterrupt):
        if args.stdio:
            server.run(transport="stdio", show_banner=False)
        else:
            server.run(
                transport="http", host=args.host, port=args.port, show_banner=False
            )


if __name__ == "__main__":
    main()
