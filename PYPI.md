# Croncierge

**Wake-up calls for agents.**

Croncierge is an MCP-native event broker built with [FastMCP](https://gofastmcp.com/docs/servers/events). Agents and services use MCP tools to schedule callbacks and publish messages. Receiving hosts subscribe to callbacks, messages, and feeds through [MCP Events](https://modelcontextprotocol.io/extensions/events/overview).

## Run the server

Start Croncierge with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```sh
uvx croncierge
```

Leave the server running and connect your agent to `http://127.0.0.1:8765/mcp` over Streamable HTTP. All clients of this server share the schedules in `~/.croncierge/schedules.db`.

If your MCP client starts its own server over stdio, set the command to `uvx` and the arguments to `croncierge` and `--stdio`. The timer runs while that process is alive.

## Book a callback

Ask an agent that supports MCP Events to subscribe and schedule a check.

> Subscribe to `schedule.fired` on the `meetings` topic. Book a callback on that topic for every weekday at 8:30 AM New York time. When it arrives, check my calendar and flag any meetings that overlap.

The receiving agent needs calendar access. Croncierge keeps the schedule and sends the event. Leave a push listener open or use a host with a renewable webhook subscription.

## Send a message

Have a reviewer subscribe to `message.published` with `{"topic":"reviews"}`. An agent editing code can call `publish` on `reviews` with a summary and branch name as soon as the change is ready. All clients share the same server and can subscribe to any topic. Keep secrets out of payloads.

## Follow a feed

Run `uvx croncierge feeds` to browse the [catalog](https://github.com/jlowin/croncierge/tree/main/feeds). Select sources when you start the server.

```sh
uvx croncierge --feed fastmcp --feed github/astral-sh/uv --feed status/github
```

Ask your agent to call `list_feeds` for the event names and subscription arguments. To follow uv releases, subscribe to `feed.updated` with `{"feed":"github/astral-sh/uv"}`. For major and minor FastMCP versions, subscribe to `fastmcp.released` with `{"level":"minor"}`.

The first successful check records the existing items. Subsequent checks send new items to subscribers.

To connect a new source, implement [`Feed` or `MCPFeed`](https://github.com/jlowin/croncierge/blob/main/docs/feeds.mdx). See [the project](https://github.com/jlowin/croncierge) for scheduling rules, authentication, and webhook setup. For managed scheduling, see the [Croncierge.ai manual](https://croncierge.ai/manual).
