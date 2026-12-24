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
  <a href="#connect-your-agent"><b>Connect your agent</b></a> &nbsp; · &nbsp;
  <a href="#mcp-events">MCP Events</a> &nbsp; · &nbsp;
  <a href="docs/inspect.mdx">Inspect a callback</a> &nbsp; · &nbsp;
  <a href="docs/welcome.mdx">Docs</a>
</p>

**Croncierge is an MCP-native event broker built with [FastMCP](https://gofastmcp.com/docs/servers/events).** Agents can schedule callbacks, publish to a topic, or subscribe to a feed. A service can publish through the same MCP tool when a build finishes or a package ships.

## Connect your agent

An MCP client can book a call using tools. To receive one, it also needs to support [MCP Events](#mcp-events). If yours doesn’t yet, [inspect a callback with the event viewer](docs/inspect.mdx).

**Run locally** with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```bash
uvx croncierge
```

Leave Croncierge running and add `http://127.0.0.1:8765/mcp` as a Streamable HTTP server in your local agent’s MCP settings. If your host launches its own server, [configure it to run `uvx croncierge --stdio`](docs/hosting.mdx#run-with-one-host).

<details>
<summary>Connect with Claude Code</summary>

In a second terminal, register the server and start a local session with the [MCP Events beta](https://code.claude.com/docs/en/mcp#subscribe-to-events-from-an-mcp-server) enabled. You’ll need Claude Code 2.1.345 or later and an eligible account and model.

```bash
claude mcp add --transport http croncierge http://127.0.0.1:8765/mcp
CLAUDE_CODE_EXPERIMENTAL_MCP_EVENTS=1 CLAUDE_CODE_EXPERIMENTAL_CODE_MODE=0 claude
```

Approve the subscription when prompted. Keep the terminal open. Quitting Claude Code or running `/clear` ends the subscription.

</details>

**[Croncierge.ai](https://croncierge.ai)** hosts scheduled callbacks by invitation. Connect to `https://croncierge.ai/mcp` and sign in with the invited Google account. In [ChatGPT](https://developers.openai.com/plugins/build/mcp-events), add it as a custom MCP plugin in a workspace that supports Events. See the [hosted manual](https://croncierge.ai/manual). To try messages and feeds, run your own server.

### Try a callback

Ask your agent to listen for callbacks.

> Subscribe to Croncierge’s `schedule.fired` event on the `meetings` topic. When a callback arrives, show me the note and check my calendar for conflicts in the next four hours.

Once it confirms the subscription, book a call.

> Book a callback in one minute on `meetings` with the note “I need 30 minutes to prepare for the design review.” Show me the schedule ID.

The agent can end its turn once it has the ID. In a minute, it receives the note. If your agent has calendar access, it can check for conflicts. Otherwise, ask it to compare the schedule ID in the event with the one on the receipt.

For a recurring callback, try “every ten minutes for the next hour” or “every weekday at nine in New York.” Your agent can [preview upcoming times](docs/schedules.mdx) and [list, pause, resume, snooze, or cancel](docs/reference/tools.mdx) schedules.

### Send a message between agents

Connect two agents to the same HTTP server. Give the reviewer the first prompt and wait until it's listening.

> Subscribe to `message.published` on `reviews`. When a message arrives, show me the branch and the author’s summary.

Then ask your coding agent in the repository.

> Use Croncierge’s `publish` tool to send a summary of the current diff to `reviews`. Include the branch name in the context.

The reviewer gets the message immediately. [Other subscribers on that topic](docs/subscriptions.mdx#receive-a-message) can receive the same message. A CI job can also call [`publish`](docs/reference/tools.mdx#publish) directly.

### Follow a release or an incident

Run `uvx croncierge feeds` to browse the [feed catalog](feeds/). Start the server with the sources you want to share.

```bash
uvx croncierge --feed fastmcp --feed github/astral-sh/uv --feed status/github
```

Ask your agent to call `list_feeds` and choose a subscription.

> Subscribe to `fastmcp.released` with `level="minor"`. Tell me when a new major or minor version is available on PyPI and include the link.

> Subscribe to `feed.updated` with `feed="status/github"` and `kind="resolved"`. When GitHub closes an incident, send me its title and link.

The first check records what's already there. After that, one check per source serves every subscriber. The [feed guide](docs/catalog.mdx) covers GitHub, PyPI, service incidents, and earthquakes. You can also [write a feed](docs/feeds.mdx#write-a-feed) or [forward events from another MCP server](docs/feeds.mdx#forward-an-mcp-event).

## MCP Events

An MCP tool call returns a receipt to the caller. The [MCP Events extension](https://modelcontextprotocol.io/extensions/events/overview) lets the server reach clients independently of that call.

| Source | [Event](docs/reference/event.mdx) | Subscription |
| --- | --- | --- |
| `create_schedule` | `schedule.fired` at each deadline | One schedule, a topic, or all schedules |
| `publish` | `message.published` immediately | One exact topic |
| [FastMCP feed](docs/feeds.mdx) | `fastmcp.released` when PyPI lists a new version | `major`, `minor`, or `all` |
| [Other built-in feeds](docs/catalog.mdx) | `feed.updated` when the source reports a change | One feed and an optional kind of change |

**The caller and subscriber can be different agents.** Each receiving host [subscribes](docs/subscriptions.mdx) separately. An event can go unheard if nobody is listening.

| Delivery | How the client receives the event |
| --- | --- |
| Push | Keeps an MCP stream open. |
| [Webhook](docs/webhooks.mdx) | Registers a verified HTTPS receiver and renews its lease. The original session can close. |
| Poll | Requests events since its last cursor. |

[The scheduler](src/croncierge/server.py) and [the message tool](src/croncierge/messages.py) use the same FastMCP Events extension. A subscribing client can choose whether to call a tool on another MCP server. [Follow a callback through the source or open the event viewer.](docs/inspect.mdx)

## Self-hosting

One process keeps time and saves schedules in `~/.croncierge/schedules.db`. All clients share one agenda and can listen to any topic. Messages use a bounded in-memory buffer that clears on restart. [Protect access](docs/hosting.mdx#protect-access) before exposing the server beyond your machine. Keep secrets out of payloads and treat them as untrusted input.

[Contributing](CONTRIBUTING.md) &nbsp; · &nbsp; [Security](SECURITY.md) &nbsp; · &nbsp; [Apache License 2.0](LICENSE)
