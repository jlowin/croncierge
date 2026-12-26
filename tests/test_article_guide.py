"""Run the documented RSS configuration through a local MCP server."""

import asyncio
from contextlib import AsyncExitStack
from dataclasses import replace
from xml.etree import ElementTree as ET

from fastmcp import Client
from fastmcp_events import EventsClientExtension, poll_events_mcp
from support import next_push, serve
from test_docs import arguments

from croncierge import FEED_EVENT, Feed, create_server, web_feeds
from croncierge.broker import Broker

ORIGIN = "https://blog.github.com"
FIRST = ("101", "/security/first/", "First post")
SECOND = ("102", "/changelog/second/", "Second post")
NEW = ("103", "/security/new/", "A new post")


def rss(*articles):
    root = ET.Element("rss", version="2.0")
    channel = ET.SubElement(root, "channel")
    for identity, path, title in articles:
        item = ET.SubElement(channel, "item")
        ET.SubElement(item, "guid", isPermaLink="false").text = identity
        ET.SubElement(item, "link").text = ORIGIN + path
        ET.SubElement(item, "title").text = title
    return ET.tostring(root)


async def test_articles_guide_push_and_restart(tmp_path, monkeypatch):
    guide = dict(arguments("catalog/articles.mdx"))
    request, filters = guide["create_articles_feed"], guide[FEED_EVENT]
    name = request["name"]
    current = rss(FIRST, SECOND)
    served = asyncio.Queue()

    async def fetch(url, *, status_only, limit):
        assert url == ORIGIN + "/feed/"
        assert not status_only and limit == 2 * 1024 * 1024
        served.put_nowait(current)
        return 200, "application/rss+xml", current

    monkeypatch.setattr(web_feeds, "_fetch", fetch)
    normal_producer = Broker.producer

    def prompt_checks(self, definition):
        source = normal_producer(self, definition)
        assert isinstance(source, Feed)
        return replace(source, every=0.05)

    monkeypatch.setattr(Broker, "producer", prompt_checks)

    def server():
        return create_server(
            tmp_path / "articles.db",
            feed_types=web_feeds.web_feed_types(origins=[ORIGIN]),
            scheduler="local",
        )

    async def observe_snapshot(client, previous=None):
        # Wait for both the fixture read and a successful broker check.
        while await served.get() != current:
            pass
        while True:
            detail = (
                await client.call_tool("get_feed", {"name": name})
            ).structured_content
            check = detail.get("check") or {}
            if check.get("status") == "ok" and check["last_success_at"] != previous:
                return check["last_success_at"]
            await asyncio.sleep(0.01)

    async with asyncio.timeout(12):
        async with (
            serve(server().http_app()) as (url, _),
            Client(url + "/mcp", extensions=[EventsClientExtension()]) as client,
            AsyncExitStack() as stack,
            asyncio.TaskGroup() as tasks,
        ):
            incoming, cursor = await next_push(
                client, FEED_EVENT, filters, stack, tasks
            )
            receipt = (
                await client.call_tool("create_articles_feed", request)
            ).structured_content
            assert {"name": receipt["name"], **receipt["config"]} == request
            assert set(receipt["events"]) == {"article.published"}
            checked = await observe_snapshot(client)
            assert not incoming.done()
            assert not (
                await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
            ).events

            current = rss(SECOND, FIRST)
            checked = await observe_snapshot(client, checked)
            assert not incoming.done()
            assert not (
                await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
            ).events

            current = rss(NEW, SECOND, FIRST)
            event = await incoming
            assert event.data == {
                "feed": name,
                "type": "article.published",
                "payload": {"url": ORIGIN + "/security/new/", "title": "A new post"},
            }
            # The source returns the same snapshot again on the next check.
            checked = await observe_snapshot(client, checked)
            await observe_snapshot(client, checked)
            replay = await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
            assert replay.events == [event]

        # A fresh server receives the same entries in another order.
        current = rss(FIRST, NEW, SECOND)
        async with (
            serve(server().http_app()) as (url, _),
            Client(url + "/mcp", extensions=[EventsClientExtension()]) as client,
        ):
            await observe_snapshot(client)
            replay = await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
            assert replay.events == [event]
