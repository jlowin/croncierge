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
  <a href="#mcp-events">MCP Events</a> &nbsp; · &nbsp;
  <a href="feeds/">Feed catalog</a> &nbsp; · &nbsp;
  <a href="docs/welcome.mdx">Documentation</a>
</p>

**Croncierge is an open-source, MCP-native event broker for AI agents.** It tracks deadlines, accepts messages, and monitors external sources. Subscribers receive updates asynchronously through [MCP Events](https://modelcontextprotocol.io/extensions/events/overview), so agents can wait for new information without spending tokens on repeated checks.

| Use case | What an agent can do |
| --- | --- |
| [Sleep](docs/schedules.mdx#one-time-alarms) | Request a callback after a fixed delay and include the context needed to resume a task. |
| [Schedule wake-ups](docs/schedules.mdx) | Set a one-time alarm, repeat at a fixed interval, or use a cron schedule in a specific time zone. |
| [Send messages between agents](docs/subscriptions.mdx#receive-a-message) | Delegate work to another agent and receive the result later without keeping a tool call open. |
| [Collect events in an inbox](docs/inboxes.mdx) | Save messages and alerts from several feeds for later review by a human or agent. |
| [Subscribe to external feeds](docs/catalog.mdx) | Follow software releases and service incidents across multiple sources with one subscription. |

## Getting started

Start the server with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```bash
uvx croncierge
```

Connect an MCP client to `http://127.0.0.1:8765/mcp` over Streamable HTTP. The [quickstart](docs/quickstart.mdx) covers agent setup and includes a terminal walkthrough.

The [CLI listener](docs/subscriptions.mdx#listen-from-a-terminal) opens a subscription from a second terminal. The following command prints the next event on the `reviews` feed and exits.

```bash
uvx croncierge listen reviews --once
```

The [event viewer](docs/inspect.mdx) in the source checkout traces a callback across two MCP servers without an AI model or API key.

## MCP Events

Croncierge is built with [FastMCP](https://gofastmcp.com/docs/servers/events). Agents use [MCP tools](docs/reference/tools.mdx) to create and manage **feeds**, each of which is a named source of events. A single [subscription](docs/subscriptions.mdx) to [`feed.event`](docs/reference/event.mdx) can combine scheduled callbacks, messages, and updates from several sources.

Automatic wake-ups require a host that supports MCP Events. Clients with tools alone can read the last 24 hours of events by default. An [inbox](docs/inboxes.mdx) keeps its entries until someone deletes them.

The [feed catalog](feeds/) includes GitHub releases, PyPI packages, and service status updates. The [Python API](docs/feeds.mdx) supports custom feeds that check an external source or forward events from another MCP server.

## Self-hosting

The [standalone server](docs/hosting.mdx) uses one SQLite database, stored at `~/.croncierge/schedules.db` by default. **All clients share access to every feed and inbox.** [Authentication](docs/hosting.mdx#protect-access) controls access to the server as a whole.

[Croncierge.ai](https://croncierge.ai) is a separate preview for hosted scheduling with its own [MCP interface](https://croncierge.ai/manual).

[Local documentation](CONTRIBUTING.md#preview-the-docs) &nbsp; · &nbsp; [Contributing](CONTRIBUTING.md) &nbsp; · &nbsp; [Security](SECURITY.md) &nbsp; · &nbsp; [Apache License 2.0](LICENSE)
