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

## Follow a release feed

Start the server with `uvx croncierge --feed fastmcp`. Croncierge records existing versions on PyPI, then checks every five minutes. Ask your agent to subscribe to `fastmcp.released` with `level="minor"` for new major and minor versions. Use `"all"` to include patch releases.

To connect a new source, implement [`Feed` or `MCPFeed`](https://github.com/jlowin/croncierge/blob/main/docs/feeds.mdx). To run a polling feed in [Dagster](https://github.com/jlowin/croncierge/tree/main/feeds#run-your-feed-in-dagster), install `croncierge[dagster]` on Python 3.11–3.14 and use `feed_sensor(my_feed)` in your definitions.

See [the project](https://github.com/jlowin/croncierge) for scheduling rules, authentication, and webhook setup. For managed scheduling, see the [Croncierge.ai manual](https://croncierge.ai/manual).
