# Croncierge

**Wake-up calls for agents.**

**Croncierge is an open-source, MCP-native event broker for AI agents.** It tracks deadlines, accepts messages, and monitors external sources. Subscribers receive updates asynchronously through [MCP Events](https://modelcontextprotocol.io/extensions/events/overview), so agents can wait for new information without spending tokens on repeated checks.

| Use case | What an agent can do |
| --- | --- |
| [Sleep](https://github.com/jlowin/croncierge/blob/main/docs/schedules.mdx#one-time-alarms) | Request a callback after a fixed delay and include the context needed to resume a task. |
| [Schedule wake-ups](https://github.com/jlowin/croncierge/blob/main/docs/schedules.mdx) | Set a one-time alarm, repeat at a fixed interval, or use a cron schedule in a specific time zone. |
| [Send messages between agents](https://github.com/jlowin/croncierge/blob/main/docs/subscriptions.mdx#receive-a-message) | Delegate work to another agent and receive the result later without keeping a tool call open. |
| [Collect events in an inbox](https://github.com/jlowin/croncierge/blob/main/docs/inboxes.mdx) | Save messages and alerts from several feeds for later review by a human or agent. |
| [Subscribe to external feeds](https://github.com/jlowin/croncierge/blob/main/docs/catalog.mdx) | Follow software releases and service incidents across multiple sources with one subscription. |

## Installation

Run the server with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```sh
uvx croncierge
```

The default endpoint is `http://127.0.0.1:8765/mcp` over Streamable HTTP. Several MCP clients can share the same server. For a single desktop client that manages its own server process, `uvx croncierge --stdio` runs until the host disconnects.

## Feeds and subscriptions

A **feed** is a named source of events. The `create_feed` tool supports clocks, topics for published messages, [built-in integrations](https://github.com/jlowin/croncierge/tree/main/feeds), and aggregates that collect events from other feeds. A [Python API](https://github.com/jlowin/croncierge/blob/main/docs/feeds.mdx) supports custom producers.

Croncierge uses [FastMCP](https://gofastmcp.com/docs/servers/events) to deliver all of these events through `feed.event`. A subscription can filter by feed, event type, or kind. The `get_feed` tool returns the subscription arguments and payload schemas for a feed.

The command below opens a push subscription to a feed named `reviews` and exits after one event. A subscription can start before the feed exists.

```sh
uvx croncierge listen reviews --once
```

A receiving host needs an open push stream or an active webhook subscription for immediate delivery. Any MCP client can read retained events with `list_events`.

## Storage and access

The standalone server stores its data in `~/.croncierge/schedules.db` and retains events for 24 hours by default. A feed configured as an [inbox](https://github.com/jlowin/croncierge/blob/main/docs/inboxes.mdx) retains events until deletion.

**All clients share access to every feed and inbox.** The [self-hosting guide](https://github.com/jlowin/croncierge/blob/main/docs/hosting.mdx) covers authentication, persistence, and running separate instances.

[GitHub](https://github.com/jlowin/croncierge) · [Quickstart](https://github.com/jlowin/croncierge/blob/main/docs/quickstart.mdx) · [MCP tools](https://github.com/jlowin/croncierge/blob/main/docs/reference/tools.mdx) · [Event schema](https://github.com/jlowin/croncierge/blob/main/docs/reference/event.mdx)
