"""Run a local callback server. Use HTTP for a lifetime independent of the caller."""

import argparse
import os
import shutil
import subprocess
import sys
from contextlib import suppress
from pathlib import Path

from fastmcp.server.auth.providers.jwt import StaticTokenVerifier

from .releases import fastmcp_releases
from .server import create_server
from .webhooks import AllowedWebhooks, encrypted_store

MINT = "mint@4.3.204"
DAGSTER = "1.13.35"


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
    elif target == "dagster":
        directory = root
        uv = shutil.which("uv")
        if not uv:
            parser.error("Install uv to run the Dagster preview.")
        if sys.version_info >= (3, 15):
            parser.error("Use Python 3.11–3.14 for the Dagster preview.")
        if not (root / "examples/dagster_preview.py").is_file():
            parser.error(f"Missing examples/dagster_preview.py in {root}.")
        print("Preparing a local Dagster instance and an MCP listener…", flush=True)
        command = [
            uv,
            "run",
            "--locked",
            "--isolated",
            "--no-dev",
            "--extra",
            "dagster",
            "--with",
            f"dagster-dg-cli=={DAGSTER}",
            "--with",
            f"dagster-webserver=={DAGSTER}",
            "python",
            "-m",
            "examples.dagster_preview",
            *flags,
        ]
    else:
        directory = root
        if not (root / "demo.py").is_file():
            parser.error(f"Missing demo.py in {root}.")
        command = [sys.executable, str(root / "demo.py"), *flags]
    if target in {"demo", "dagster"} and os.name == "posix":
        # Give the preview ownership of the signal and time for MCP cleanup.
        os.chdir(directory)
        os.execv(command[0], command)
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
    dev = commands.add_parser(
        "dev",
        help="Open the docs, callback viewer or a local Dagster project",
        description="Try Croncierge from a source checkout.",
        epilog="Extra arguments go to the selected command. Use --no-open to print its URL.",
    )
    dev.add_argument(
        "target",
        choices=("docs", "demo", "dagster"),
        help="docs opens Mintlify, demo opens the callback viewer, dagster opens a live release report",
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
        "--feed", choices=["fastmcp"], help="Watch FastMCP releases on PyPI"
    )
    args = parser.parse_args()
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
    feeds = [fastmcp_releases] if args.feed == "fastmcp" else []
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
