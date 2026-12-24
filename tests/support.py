"""Loopback servers and push subscriptions for protocol tests."""

import asyncio
import socket
import ssl
from contextlib import aclosing, asynccontextmanager

import trustme
import uvicorn
from fastmcp_events import subscribe_events


async def next_push(client, event, arguments, stack, tasks):
    """Open a stream and wait until its initial cursor is ready before publishing."""
    subscription = subscribe_events(client, event, arguments, delivery="push")
    stream = await stack.enter_async_context(aclosing(aiter(subscription)))
    incoming = tasks.create_task(anext(stream))
    while subscription.cursor is None:
        if incoming.done():
            raise AssertionError("Push stream completed without becoming ready")
        await asyncio.sleep(0.01)
    return incoming, subscription.cursor


@asynccontextmanager
async def serve(app, cert_dir=None):
    keyfile = certfile = None
    context = None
    scheme = "http"
    if cert_dir:
        ca = trustme.CA()
        cert = ca.issue_cert("127.0.0.1")
        cert.private_key_pem.write_to_path(cert_dir / "key.pem")
        cert.cert_chain_pems[0].write_to_path(cert_dir / "cert.pem")
        context = ssl.create_default_context()
        ca.configure_trust(context)
        scheme = "https"
        keyfile = str(cert_dir / "key.pem")
        certfile = str(cert_dir / "cert.pem")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        config = uvicorn.Config(
            app,
            log_level="error",
            access_log=False,
            ssl_keyfile=keyfile,
            ssl_certfile=certfile,
        )
        runner = uvicorn.Server(config)
        task = asyncio.create_task(runner.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(10):
                while not runner.started:
                    if task.done():
                        await task
                        raise RuntimeError("Failed to start loopback test server")
                    await asyncio.sleep(0.01)
            yield f"{scheme}://127.0.0.1:{sock.getsockname()[1]}", context
        finally:
            runner.should_exit = True
            await task
