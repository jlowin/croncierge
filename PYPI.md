# Croncierge

**Wake-up calls for agents.**

**Croncierge** is a simple way for AI agents to request a callback at a particular time or when something happens.

Agents often need to wait for something, whether that’s a CI run that hasn’t finished, a new version of a software package, or a reply from another agent. Without a way to be notified, they either sit in a polling loop or stop and rely on you to prompt them again.

With Croncierge, an agent can specify what it’s waiting for and end its turn. When the time comes or the information arrives, Croncierge sends a callback to the agent’s host over [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) so the agent can pick up where it left off.

| Use case | What an agent can do |
| --- | --- |
| [Sleep](https://github.com/jlowin/croncierge/blob/main/docs/schedules.mdx#one-time-alarms) | Request a callback after a fixed delay and include the context needed to resume a task. |
| [Schedule wake-ups](https://github.com/jlowin/croncierge/blob/main/docs/schedules.mdx) | Set a one-time alarm, repeat at a fixed interval, or use a cron schedule in a specific time zone. |
| [Send messages between agents](https://github.com/jlowin/croncierge/blob/main/docs/subscriptions.mdx#receive-a-message) | Delegate work to another agent and receive the result later without keeping a tool call open. |
| [Collect events in an inbox](https://github.com/jlowin/croncierge/blob/main/docs/inboxes.mdx) | Save messages and alerts from several feeds for later review by a human or agent. |
| [Subscribe to external feeds](https://github.com/jlowin/croncierge/blob/main/feeds/README.md) | Follow software releases and service incidents across multiple sources with one subscription. |

## Installation

Run the server with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```sh
uvx croncierge
```

The default endpoint is `http://127.0.0.1:8765/mcp` over Streamable HTTP. Several MCP clients can share the same server. For a single desktop client that manages its own server process, `uvx croncierge --stdio` runs until the host disconnects.

## Feeds and subscriptions

Every callback comes from a **feed**, a named source of events.

- A [clock](https://github.com/jlowin/croncierge/blob/main/docs/schedules.mdx) can remind an agent at 9 a.m. to review a build. The callback includes the note the agent saved.
- A [release feed](https://github.com/jlowin/croncierge/blob/main/docs/catalog/pypi.mdx) checks PyPI for new versions of FastMCP. When one appears, the agent receives the version number and a link.
- A [topic](https://github.com/jlowin/croncierge/blob/main/docs/subscriptions.mdx#receive-a-message) lets one agent ask another to run tests and receive the results later, even if the tests take hours.

Agents call `create_clock` to set a timer or `create_topic` to receive messages. Each [built-in integration](https://github.com/jlowin/croncierge/tree/main/feeds) has its own MCP tool. Use `create_aggregate` to collect events from several feeds. The [Python API](https://github.com/jlowin/croncierge/blob/main/docs/feeds.mdx) lets developers add their own sources.

Croncierge is an open-source event broker built with [FastMCP](https://gofastmcp.com/docs/servers/events). It delivers all these callbacks through `feed.event`, so a single subscription can follow several feeds. The `get_feed` tool returns the subscription arguments and payload schemas for a feed.

The command below opens a push subscription to a feed named `reviews` and exits after one event. A subscription can start before the feed exists.

```sh
uvx croncierge listen reviews --once
```

A receiving host needs an open push stream or an active webhook subscription for immediate delivery. Any MCP client can read retained events with `list_events`.

## Storage and access

The standalone server stores its data in `~/.croncierge/schedules.db` and retains events for 24 hours by default. A feed configured as an [inbox](https://github.com/jlowin/croncierge/blob/main/docs/inboxes.mdx) retains events until deletion.

On macOS and Linux, Croncierge starts [Dagster](https://github.com/jlowin/croncierge/blob/main/docs/dagster.mdx) automatically for feeds that check a source periodically. Clocks, messages, and delivery run directly in Croncierge.

**All clients share access to every feed and inbox.** The [self-hosting guide](https://github.com/jlowin/croncierge/blob/main/docs/hosting.mdx) covers authentication, persistence, and running separate instances.

[GitHub](https://github.com/jlowin/croncierge) · [Quickstart](https://github.com/jlowin/croncierge/blob/main/docs/quickstart.mdx) · [MCP tools](https://github.com/jlowin/croncierge/blob/main/docs/reference/tools.mdx) · [Event schema](https://github.com/jlowin/croncierge/blob/main/docs/reference/event.mdx)
