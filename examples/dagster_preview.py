"""Open the FastMCP report in Dagster and receive its MCP events in this terminal."""

import argparse
import asyncio
import os
import secrets
import signal
import tempfile
import webbrowser
from contextlib import aclosing, asynccontextmanager
from pathlib import Path

import httpx2
from fastmcp import Client
from fastmcp_events import EventsClientExtension, subscribe_events

from examples.local import LOCAL, broker, free_port

ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT / "feeds/fastmcp_releases/dagster_feed.py"
ASSET = "fastmcp_release_report"
TOPICS = ("fastmcp-report", "fastmcp-releases")


async def wait_for_asset(url: str, child: asyncio.subprocess.Process) -> None:
    """Wait for the definitions to load before opening the asset page."""
    query = "{ assetNodes { assetKey { path } } }"
    async with httpx2.AsyncClient(trust_env=False, timeout=3) as http:
        async with asyncio.timeout(90):
            while child.returncode is None:
                try:
                    response = await http.post(f"{url}/graphql", json={"query": query})
                    if response.status_code == 200:
                        data = response.json()["data"] or {}
                        nodes = data.get("assetNodes") or []
                        if any(node["assetKey"]["path"] == [ASSET] for node in nodes):
                            return
                except httpx2.TransportError:
                    pass
                except (KeyError, TypeError, ValueError, AttributeError):
                    raise RuntimeError("Unexpected Dagster startup response.") from None
                await asyncio.sleep(0.25)
    raise RuntimeError("Dagster stopped before it could load the report.")


@asynccontextmanager
async def dagster(home: Path, endpoint: str, token: str):
    port = free_port()
    url = f"http://{LOCAL}:{port}"
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("DAGSTER_", "DG_", "CRONCIERGE_"))
    }
    env.update(
        DAGSTER_HOME=str(home),
        DAGSTER_DISABLE_TELEMETRY="1",
        CRONCIERGE_FEED_URL=endpoint,
        CRONCIERGE_FEED_TOKEN=token,
    )
    with tempfile.TemporaryFile() as logs:
        child = await asyncio.create_subprocess_exec(
            "dg",
            "dev",
            "--host",
            LOCAL,
            "--port",
            str(port),
            "-f",
            str(PROJECT),
            env=env,
            cwd=home,
            stdout=logs,
            stderr=logs,
            start_new_session=True,
        )
        try:
            try:
                await wait_for_asset(url, child)
            except (TimeoutError, RuntimeError) as error:
                logs.seek(0)
                detail = (
                    logs.read().decode(errors="replace").replace(token, "[redacted]")
                )
                raise RuntimeError(
                    f"Could not load the Dagster report.\n{detail[-1800:]}"
                ) from error
            yield f"{url}/assets/{ASSET}", child
        finally:
            if child.returncode is None:
                if os.name == "posix":
                    child.send_signal(signal.SIGINT)
                else:
                    child.terminate()
                try:
                    await asyncio.wait_for(child.wait(), timeout=15)
                except TimeoutError:
                    if os.name == "posix":
                        os.killpg(child.pid, signal.SIGKILL)
                    else:
                        child.kill()
                    await child.wait()


async def listen(subscription):
    async with aclosing(aiter(subscription)) as stream:
        async for event in stream:
            print(
                event.model_dump_json(by_alias=True, exclude_none=True, indent=2),
                flush=True,
            )
    raise RuntimeError("Lost the Croncierge push connection.")


async def run(home: Path, *, open_browser: bool) -> None:
    token = secrets.token_urlsafe(32)
    async with (
        broker(home / "agenda.db", token=token) as server,
        Client(
            server["url"], auth=token, extensions=[EventsClientExtension()]
        ) as client,
        asyncio.TaskGroup() as tasks,
    ):
        streams = [
            subscribe_events(
                client, "message.published", {"topic": topic}, delivery="push"
            )
            for topic in TOPICS
        ]
        listeners = [tasks.create_task(listen(stream)) for stream in streams]
        async with asyncio.timeout(20):
            while any(stream.cursor is None for stream in streams):
                await asyncio.sleep(0.02)
        print(f"Croncierge  {server['url']}  (PID {server['pid']})", flush=True)
        print(f"Listening on {', '.join(TOPICS)} via MCP push.", flush=True)
        async with dagster(home, server["url"], token) as (url, child):
            print(f"Dagster     {url}", flush=True)
            print(
                "\nClick Materialize. Compare the event_id in Dagster with the eventId here."
                "\nPress Ctrl+C to stop both servers.\n",
                flush=True,
            )
            if open_browser:
                asyncio.get_running_loop().run_in_executor(None, webbrowser.open, url)
            status = await child.wait()
            if status:
                raise RuntimeError(f"Dagster stopped with exit code {status}.")
            for task in listeners:
                task.cancel()


async def preview(home: Path, *, open_browser: bool) -> None:
    task = asyncio.create_task(run(home, open_browser=open_browser))
    if os.name == "posix":
        loop = asyncio.get_running_loop()

        def stop() -> None:
            # When a pipe closes, SIGHUP can follow Ctrl+C while Dagster is
            # still shutting down. Let the first cancellation finish cleanup.
            if not task.cancelling():
                task.cancel()

        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            loop.add_signal_handler(sig, stop)
    try:
        await task
    except asyncio.CancelledError:
        pass


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-open", action="store_true", help="Print the Dagster URL.")
    args = parser.parse_args()
    os.environ["no_proxy"] = os.environ["NO_PROXY"] = "127.0.0.1,localhost,::1"
    with tempfile.TemporaryDirectory(prefix="croncierge-dagster-") as tmp:
        asyncio.run(preview(Path(tmp), open_browser=not args.no_open))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
