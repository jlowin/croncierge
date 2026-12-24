<p align="center">
  <picture>
    <source media="(prefers-reduced-motion: no-preference) and (prefers-color-scheme: dark)" srcset="docs/images/bells-dark.webp">
    <source media="(prefers-reduced-motion: no-preference)" srcset="docs/images/bells.webp">
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/bells-still-dark.webp">
    <img src="docs/images/bells-still.webp" width="960" alt="">
  </picture>
  <br>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/wordmark-dark.png">
    <img src="docs/images/wordmark-light.png" width="340" alt="Croncierge">
  </picture>
</p>

<p align="center">
  <code>* * * * *</code><br>
  <strong>Wake-up calls for agents.</strong>
</p>

<p align="center">
  <a href="#getting-started"><b>Getting started</b></a> &nbsp; · &nbsp;
  <a href="#feeds">Feeds</a> &nbsp; · &nbsp;
  <a href="#mcp-events">MCP Events</a> &nbsp; · &nbsp;
  <a href="docs/welcome.mdx">Documentation</a>
</p>

**Croncierge is an open-source event broker for AI agents.** It uses [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) to deliver scheduled callbacks, messages between agents, and updates from external systems.

Croncierge runs independently of its clients, so the agent that schedules a callback can disconnect as soon as the server accepts it. When the callback is due, Croncierge sends an event to each subscribed client. The receiving host decides whether to start an agent and which tools it can use.

## Getting started

Start the server with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```bash
uvx croncierge
```

The server listens at `http://127.0.0.1:8765/mcp` over Streamable HTTP. Multiple agents can connect to the same process. The [quickstart](docs/quickstart.mdx) covers client configuration and how to verify a callback.

The CLI can open a push subscription to the running server. This command listens for the next event on the `reviews` feed.

```bash
uvx croncierge listen reviews --once
```

The [event viewer](docs/inspect.mdx) in the source checkout traces a scheduled callback across two MCP servers without requiring a model or API key.

## Feeds

A **feed** is a named source of events. The [`create_feed` tool](docs/reference/tools.mdx#create_feed) configures how a feed produces events and how long it keeps them.

| Feed type | Source of events |
| --- | --- |
| [Clock](docs/schedules.mdx) | A one-time deadline, a fixed interval, or a cron schedule. |
| [Topic](docs/subscriptions.mdx#publish-from-a-service) | Messages published by an agent or service through the `publish` tool. |
| [Catalog](docs/catalog.mdx) | Changes detected by a [built-in integration](feeds/). Each source is checked once per interval, regardless of how many clients subscribe. |
| [Aggregate](docs/inboxes.mdx#collect-several-feeds-in-one-inbox) | Copies of new events from one or more existing feeds. |

By default, events remain available for 24 hours. Any feed can be configured as an [inbox](docs/inboxes.mdx) to retain events until explicit deletion. Delivery and reading leave the stored events intact.

The [Python API](docs/feeds.mdx) supports custom feeds that periodically check a source or forward events from another MCP server.

## MCP Events

Croncierge is built with [FastMCP](https://gofastmcp.com/docs/servers/events) and exposes a single MCP event, [`feed.event`](docs/reference/event.mdx). Each event carries the feed name, the producer’s event type, and a typed payload. A single [subscription](docs/subscriptions.mdx) can select multiple feeds and event types. The `get_feed` tool returns the subscription arguments and payload schemas for a feed.

Immediate delivery requires an open push stream or a [webhook](docs/webhooks.mdx) with an active lease. Clients that only support MCP tools can retrieve retained events with `list_events`.

## Self-hosting

The [standalone server](docs/hosting.mdx) uses one SQLite database, stored at `~/.croncierge/schedules.db` by default. **All clients share access to every feed and inbox.** [Authentication](docs/hosting.mdx#protect-access) controls access to the server as a whole.

[Croncierge.ai](https://croncierge.ai) is a separate preview for hosted scheduling with its own [MCP interface](https://croncierge.ai/manual).

[Local documentation](CONTRIBUTING.md#preview-the-docs) &nbsp; · &nbsp; [Contributing](CONTRIBUTING.md) &nbsp; · &nbsp; [Security](SECURITY.md) &nbsp; · &nbsp; [Apache License 2.0](LICENSE)
