"""Watch a real MCP callback cross two loopback servers. Run with uv run croncierge dev demo."""

import argparse
import asyncio
import json
import logging
import os
import secrets
import signal
import socket
import sys
import tempfile
import webbrowser
from collections import deque
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

import httpx2
import uvicorn
from fastmcp import Client
from fastmcp.exceptions import ToolError
from pydantic import ValidationError
from starlette.applications import Starlette
from starlette.middleware.trustedhost import TrustedHostMiddleware
from starlette.responses import (
    FileResponse,
    HTMLResponse,
    JSONResponse,
    PlainTextResponse,
    Response,
    StreamingResponse,
)
from starlette.routing import Route

from examples.viewer_feeds import Watches
from examples.worker import Conflict, Worker, connected

logger = logging.getLogger(__name__)
EXAMPLES = Path(__file__).resolve().parent / "examples"
LOCAL = "127.0.0.1"


def loopback(value: str) -> str:
    url = urlsplit(value)
    if (
        url.scheme != "http"
        or url.hostname not in {LOCAL, "localhost", "::1"}
        or url.username is not None
        or url.query
        or url.fragment
    ):
        raise argparse.ArgumentTypeError(
            "Use a loopback HTTP endpoint such as http://127.0.0.1:8765/mcp"
        )
    return value


@asynccontextmanager
async def process(args: list[str], *, token: str | None = None):
    """Launch a real MCP process, then prove that tools/list works on its port."""
    with socket.socket() as sock:
        sock.bind((LOCAL, 0))
        port = sock.getsockname()[1]
    url = f"http://{LOCAL}:{port}/mcp"
    env = {k: v for k, v in os.environ.items() if not k.startswith("CRONCIERGE_")}
    if token:
        env["INBOX_TOKEN"] = token
    with tempfile.TemporaryFile() as logs:
        child = await asyncio.create_subprocess_exec(
            sys.executable,
            *args,
            str(port),
            env=env,
            stdout=logs,
            stderr=logs,
            # The viewer cancels its schedules before terminating its servers.
            start_new_session=True,
        )
        try:
            async with asyncio.timeout(35):
                while child.returncode is None:
                    try:
                        _, writer = await asyncio.open_connection(LOCAL, port)
                    except OSError:
                        await asyncio.sleep(0.05)
                        continue
                    writer.close()
                    await writer.wait_closed()
                    break
                else:
                    logs.seek(0)
                    raise RuntimeError(logs.read().decode(errors="replace")[-1500:])
                async with Client(url, auth=token) as client:
                    tools = [t.name for t in await client.list_tools()]
            yield {"url": url, "pid": child.pid, "tools": tools}
        finally:
            if child.returncode is None:
                child.terminate()
                try:
                    await asyncio.wait_for(child.wait(), timeout=5)
                except TimeoutError:
                    child.kill()
                    await child.wait()


class Desk:
    """Expose a bounded activity log and the demo's own two schedule slots."""

    def __init__(self, scheduler, inbox, args):
        self.args = args
        self.worker: Worker
        self.watches: Watches
        self.trace: deque[dict] = deque(maxlen=100)
        self.sequence = 0
        self.changed = asyncio.Event()
        self.stopping = False
        self.report(
            "ready",
            scheduler=scheduler,
            inbox=inbox,
            seconds=args.delay,
            note=args.note,
        )
        self.ready = self.trace[0]

    def notify(self):
        self.changed.set()
        self.changed = asyncio.Event()

    def report(self, stage, **data):
        self.sequence += 1
        record = {
            "stage": stage,
            "id": self.sequence,
            "at": datetime.now(UTC).isoformat(timespec="milliseconds"),
            **data,
        }
        self.trace.append(record)
        self.notify()
        if self.args.once:
            print(json.dumps(record), flush=True)
        else:
            print(
                f"{record['at'][11:23]} UTC   {stage:<10} {data.get('path', data.get('reason', ''))}",
                flush=True,
            )

    async def stream(self, request):
        async def updates():
            while not self.stopping:
                changed = self.changed
                records = list(self.trace)
                if records[0]["stage"] != "ready":
                    records.insert(0, self.ready)
                records.append(
                    {
                        "stage": "state",
                        "schedules": {
                            k: s.model_dump(mode="json")
                            for k, s in self.worker.active.items()
                        },
                        "feeds": self.watches.snapshot(),
                        "forms": self.watches.forms,
                        "external": self.watches.external,
                        "interval": self.worker.ping_seconds,
                        "pings": self.worker.pings,
                        "disconnected": self.worker.disconnected,
                    }
                )
                yield "data: " + json.dumps(records) + "\n\n"
                await changed.wait()

        return StreamingResponse(
            updates(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-store"},
        )

    async def command(self, request):
        if request.headers.get("origin") != str(request.base_url).rstrip("/"):
            return Response(status_code=403)
        if self.worker.disconnected:
            return PlainTextResponse(
                "The worker disconnected. Restart the demo.", status_code=503
            )
        if request.url.path == "/schedules":
            data = None
        else:
            if (
                request.headers.get("content-type", "").split(";")[0]
                != "application/json"
            ):
                return Response(status_code=415)
            try:
                data = await request.json()
            except ValueError:
                return Response(status_code=400)
            if not isinstance(data, dict) or data.get("kind", "wake") not in (
                "wake",
                "ping",
            ):
                return Response(status_code=400)
        try:
            async with self.worker.lock:
                if request.url.path == "/feeds/status" and data is not None:
                    await self.watches.refresh(data)
                    return Response(status_code=204)
                if request.url.path == "/feeds" and data is not None:
                    try:
                        if request.method == "POST":
                            return JSONResponse(
                                await self.watches.add(data), status_code=201
                            )
                        await self.watches.stop(data)
                        return Response(status_code=204)
                    except ValidationError as exc:
                        error = exc.errors(include_input=False)[0]
                        field = ".".join(map(str, error["loc"])) or "name"
                        return PlainTextResponse(
                            f"{field}: {error['msg']}", status_code=400
                        )
                    except (ValueError, ToolError) as exc:
                        return PlainTextResponse(str(exc), status_code=400)
                if data is None:
                    return JSONResponse(await self.worker.inspect())
                return await self._control(request.method, data)
        except Conflict as exc:
            return PlainTextResponse(str(exc), status_code=409)
        except Exception as exc:
            logger.exception("Demo command failed")
            reason = str(exc) or type(exc).__name__
            self.report("failed", reason=reason)
            return PlainTextResponse(reason, status_code=502)

    async def _control(self, method: str, data: dict):
        kind = data.get("kind", "wake")
        if method == "POST":
            note = data.get("note", "")
            seconds = data.get("seconds", self.args.delay)
            if (
                set(data) - {"kind", "note", "seconds"}
                or not isinstance(note, str)
                or len(note) > 240
                or type(seconds) is not int
                or not 2 <= seconds <= 120
                or (kind == "ping" and "seconds" in data)
            ):
                return PlainTextResponse(
                    "Use a wake-up delay of 2 to 120 seconds and a note up to 240 characters.",
                    status_code=400,
                )
            await self.worker.create(kind, note, seconds)
        else:
            schedule_id = data.get("schedule_id")
            if not isinstance(schedule_id, str) or not schedule_id:
                return Response(status_code=400)
            if method == "DELETE":
                if set(data) - {"kind", "schedule_id"}:
                    return Response(status_code=400)
                action = "cancel"
            else:
                action = data.get("action")
                allowed = ("pause", "resume") if kind == "ping" else ("snooze",)
                if (
                    set(data) - {"kind", "action", "schedule_id"}
                    or action not in allowed
                ):
                    return Response(status_code=400)
            await self.worker.change(kind, action, schedule_id)
        return Response(status_code=202)


async def viewer(desk):
    desk.watches = Watches(
        desk.worker, external=bool(desk.args.url), notify=desk.notify
    )
    if (
        not desk.args.no_catalog
        and "list_feed_types" in desk.ready["scheduler"]["tools"]
    ):
        await desk.watches.discover()
    docs = EXAMPLES.parent / "docs"
    assets = {
        "/favicon.svg": docs / "images" / "favicon.svg",
        "/wordmark-light.png": docs / "images" / "wordmark-light.png",
        "/wordmark-dark.png": docs / "images" / "wordmark-dark.png",
        "/bells.js": docs / "bells.js",
        "/viewer.js": EXAMPLES / "viewer.js",
        "/viewer.css": EXAMPLES / "viewer.css",
    }

    async def asset(request):
        return FileResponse(assets[request.scope["path"]])

    async def index(request):
        return HTMLResponse(
            (EXAMPLES / "viewer.html").read_text(encoding="utf-8"),
            headers={
                "Content-Security-Policy": "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
                "Cache-Control": "no-store",
            },
        )

    @asynccontextmanager
    async def lifespan(app):
        yield
        # Uvicorn re-raises the original signal after application shutdown.
        # Finish cancelling the demo schedules before it reaches asyncio.run.
        await desk.watches.close()
        await desk.worker.close()

    class Viewer(uvicorn.Server):
        def handle_exit(self, sig, frame):
            desk.stopping = True
            desk.changed.set()
            super().handle_exit(sig, frame)

    app = Starlette(
        lifespan=lifespan,
        routes=[
            Route("/", index),
            *(Route(path, asset) for path in assets),
            Route("/trace", desk.stream),
            Route("/call", desk.command, methods=["POST", "PATCH", "DELETE"]),
            Route("/feeds/status", desk.command, methods=["POST"]),
            Route("/feeds", desk.command, methods=["POST", "DELETE"]),
            Route("/schedules", desk.command, methods=["POST"]),
        ],
    )
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=[LOCAL])
    with socket.socket() as sock:
        sock.bind((LOCAL, 0))
        # Accept connections as soon as the terminal or browser sees the URL.
        sock.listen()
        url = f"http://{LOCAL}:{sock.getsockname()[1]}"
        config = uvicorn.Config(
            app, log_level="error", access_log=False, timeout_graceful_shutdown=2
        )
        runner = Viewer(config)
        print(
            f"\n  Open {url} to schedule a callback. Press Ctrl+C to stop.\n",
            flush=True,
        )
        if not desk.args.no_open:
            asyncio.get_running_loop().run_in_executor(None, webbrowser.open, url)
        await runner.serve(sockets=[sock])


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--url", type=loopback, help="Connect to an existing local Croncierge endpoint."
    )
    parser.add_argument(
        "--no-open",
        action="store_true",
        help="Print the viewer URL without opening a browser.",
    )
    parser.add_argument(
        "--once", action="store_true", help="Run once, print JSON Lines and exit."
    )
    parser.add_argument(
        "--note", default="", help="A short note to pass through the callback."
    )
    parser.add_argument(
        "--delay", type=int, default=8, help="Delay in seconds, from 2 to 120."
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(".croncierge/demo"),
        help="Local receipt directory.",
    )
    parser.add_argument(
        "--no-catalog",
        action="store_true",
        help="Hide public feed creation in this demo.",
    )
    args = parser.parse_args()
    if not 2 <= args.delay <= 120 or len(args.note) > 240:
        parser.error("Use a delay of 2 to 120 seconds and a note up to 240 characters.")
    args.output = args.output.resolve()
    if not args.once:
        print("Connecting to Croncierge and starting a local review inbox…", flush=True)
    os.environ["NO_PROXY"] = "127.0.0.1,localhost,::1"
    with tempfile.TemporaryDirectory() as tmp:
        async with AsyncExitStack() as stack:
            scheduler: dict
            if args.url:
                async with httpx2.AsyncClient(trust_env=False) as http:
                    status = (await http.post(args.url, json={})).status_code
                async with Client(
                    args.url, auth=os.getenv("CRONCIERGE_TOKEN")
                ) as client:
                    scheduler = {
                        "url": args.url,
                        "unauthenticated_status": status,
                        "tools": [t.name for t in await client.list_tools()],
                    }
            else:
                os.environ.pop("CRONCIERGE_TOKEN", None)
                scheduler = await stack.enter_async_context(
                    process(
                        [
                            "-m",
                            "croncierge.cli",
                            *(["--no-catalog"] if args.no_catalog else []),
                            "--db",
                            str(Path(tmp) / "agenda.db"),
                            "--port",
                        ]
                    )
                )
            token = secrets.token_urlsafe()
            inbox = await stack.enter_async_context(
                process([str(EXAMPLES / "inbox.py"), str(args.output)], token=token)
            )
            if not args.once:
                print(
                    "  Croncierge  ",
                    scheduler["url"],
                    "\n  Review inbox",
                    inbox["url"],
                    flush=True,
                )
            desk = Desk(scheduler, inbox, args)
            async with connected(
                scheduler["url"], inbox["url"], token, args.output, desk.report
            ) as worker:
                desk.worker = worker
                if args.once:
                    async with asyncio.timeout(args.delay + 45):
                        async with worker.lock:
                            await worker.create("wake", args.note, args.delay)
                        await worker.delivered.wait()
                        if worker.disconnected:
                            raise RuntimeError(
                                "Lost the worker before verifying the callback."
                            )
                else:
                    await viewer(desk)


if __name__ == "__main__":
    # Let both SIGTERM and Ctrl+C unwind the subprocess context managers.
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
