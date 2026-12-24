"""Run a local callback server. Use HTTP for a lifetime independent of the caller."""

import argparse
import os
import shutil
import subprocess
import sys
from contextlib import suppress
from pathlib import Path

from fastmcp.server.auth.providers.jwt import StaticTokenVerifier

from .catalog import available_feeds, get_feed
from .server import create_server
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
        description="Scheduled callbacks and messages over MCP Events. Start the HTTP server by default.",
        allow_abbrev=False,
    )
    commands = parser.add_subparsers(
        dest="command", title="commands", metavar="[command]"
    )
    commands.add_parser("feeds", help="List built-in feeds without starting the server")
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
        help="SQLite agenda (default: %(default)s)",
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
        help="Enable a built-in feed. Repeat to enable more. See 'croncierge feeds'.",
    )
    args = parser.parse_args()
    if args.command == "feeds":
        for info in available_feeds():
            print(f"{info.id:<37} {info.every_seconds / 60:>2g}m  {info.description}")
        return
    if args.command == "dev":
        _dev(dev, args.target, args.flags)
        return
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
    if len(set(args.feed)) != len(args.feed):
        parser.error("Pass each --feed ID only once.")
    try:
        feeds = [get_feed(name) for name in args.feed]
    except ValueError as exc:
        parser.error(f"argument --feed: invalid choice. {exc}")
    server = create_server(args.db, auth=auth, webhooks=hooks, feeds=feeds)
    with suppress(KeyboardInterrupt):
        if args.stdio:
            server.run(transport="stdio", show_banner=False)
        else:
            server.run(
                transport="http", host=args.host, port=args.port, show_banner=False
            )


if __name__ == "__main__":
    main()
