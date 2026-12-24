import asyncio
from datetime import timedelta

import pytest
from cryptography.fernet import Fernet
from fastmcp import Client
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp_events import (
    EventsClientExtension,
    new_webhook_secret,
    subscribe_webhook,
    verify_webhook,
)
from fastmcp_events.webhook_delivery import _Failure
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from support import serve

from croncierge import FEED_EVENT, AllowedWebhooks, create_server
from croncierge.webhooks import encrypted_store


@pytest.mark.parametrize("overdue", [False, True])
async def test_signed_lease_survives_renewal_restart_and_retry(tmp_path, overdue):
    secret = new_webhook_secret()
    key = Fernet.generate_key().decode()
    token = "dev-owner"
    completed = asyncio.Event()
    received = []

    async def receive(request):
        message = verify_webhook(secret, request.headers, await request.body())
        if message.get("type") == "verification":
            return JSONResponse({"challenge": message["challenge"]})
        if message.get("type") == "gap":
            return Response(status_code=204)
        received.append((request.headers["webhook-id"], message))
        if len(received) == 1:
            return Response(status_code=503)
        completed.set()
        return Response(status_code=204)

    receiver = Starlette(routes=[Route("/receive", receive, methods=["POST"])])
    async with serve(receiver, tmp_path) as (origin, tls), asyncio.timeout(18):

        def app():
            hooks = AllowedWebhooks(
                [origin],
                allow_private_addresses=True,
                ssl_context=tls,
                store=encrypted_store(tmp_path / "leases", key),
                interval=0.1,
                min_ttl=timedelta(milliseconds=250),
            )
            auth = StaticTokenVerifier(
                tokens={token: {"client_id": "test", "sub": "owner"}}
            )
            return create_server(
                tmp_path / "cron.db", auth=auth, webhooks=hooks
            ).http_app()

        async with serve(app()) as (url, _):
            async with Client(
                url + "/mcp", auth=token, extensions=[EventsClientExtension()]
            ) as host:
                target = origin + "/receive"
                lease = await subscribe_webhook(
                    host,
                    FEED_EVENT,
                    {"feeds": ["test"]},
                    url=target,
                    secret=secret,
                    ttl_ms=1500,
                )
                renewed = await subscribe_webhook(
                    host,
                    FEED_EVENT,
                    {"feeds": ["test"]},
                    url=target,
                    secret=secret,
                    ttl_ms=40000,
                    cursor=lease.cursor,
                )
                assert lease.refresh_before is not None
                assert renewed.refresh_before is not None
                assert (
                    renewed.id == lease.id
                    and renewed.refresh_before > lease.refresh_before
                )
            async with Client(url + "/mcp", auth=token) as caller:
                await caller.call_tool(
                    "create_feed",
                    {"name": "test", "type": "clock", "config": {"when": "in 3s"}},
                )
        for path in (tmp_path / "leases").rglob("*"):
            if path.is_file():
                assert secret.encode() not in path.read_bytes()
                assert token.encode() not in path.read_bytes()
        if overdue:
            # The original process is gone before this reminder comes due.
            await asyncio.sleep(3.1)
        async with serve(app()):
            await completed.wait()
        assert len(received) == 2
        assert received[0][0] == received[1][0]
        assert received[0][1]["eventId"] == received[1][1]["eventId"]
        assert received[1][1]["data"]["feed"] == "test"
        assert received[1][1]["data"]["type"] == "clock.fired"


@pytest.mark.parametrize(
    "origins",
    [
        [],
        ["http://example.org"],
        ["https://example.org/hook"],
        ["https://example.org?token=x"],
        ["https://user@example.org"],
        ["https://example.org:0"],
    ],
)
def test_invalid_origin_configuration_is_rejected(origins):
    with pytest.raises(ValueError):
        AllowedWebhooks(origins)


async def test_removed_origin_cannot_receive_a_previously_authorized_delivery():
    hooks = AllowedWebhooks(["https://new.example.org"])
    with pytest.raises(_Failure) as exc:
        await hooks._pinned_address("old.example.org", 443)
    assert exc.value.retry is False
