"""Start a local HTTP MCP server and check discovery before handing it to a client."""

import asyncio
import os
import socket
import sys
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path

from fastmcp import Client

LOCAL = "127.0.0.1"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind((LOCAL, 0))
        return sock.getsockname()[1]


def broker(database: Path, *, token: str | None = None):
    return process(
        ["-m", "croncierge.cli", "--db", str(database), "--port"],
        token=token,
        token_env="CRONCIERGE_TOKEN",
    )


@asynccontextmanager
async def process(
    args: list[str], *, token: str | None = None, token_env: str = "INBOX_TOKEN"
):
    """Launch a real MCP process, then prove that tools/list works on its port."""
    port = free_port()
    url = f"http://{LOCAL}:{port}/mcp"
    env = {k: v for k, v in os.environ.items() if not k.startswith("CRONCIERGE_")}
    if token:
        env[token_env] = token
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
                    detail = logs.read().decode(errors="replace")
                    if token:
                        detail = detail.replace(token, "[redacted]")
                    raise RuntimeError(detail[-1500:])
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
