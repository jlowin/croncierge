# External feeds

Ask an agent [connected to Croncierge](../docs/quickstart.mdx#connect-your-agent) to follow a package, repository, or service.

> Subscribe to Croncierge’s PyPI feed for FastMCP. Send me the version number and a link for each new release.

The first check skips existing versions. On later checks, Croncierge sends each new stable release to subscribers. You can [check when the feed last ran](../docs/catalog.mdx#check-a-feed) before the next release. To try it in a browser, choose [Add feed in the viewer](../docs/inspect.mdx#add-a-feed).

| Source | Example | Default interval |
| --- | --- | --- |
| [PyPI releases](../docs/catalog/pypi.mdx) | `fastmcp` | 5 min |
| [npm releases](../docs/catalog/npm.mdx) | `@modelcontextprotocol/sdk` | 10 min |
| [GitHub releases](../docs/catalog/github.mdx) | `PrefectHQ/fastmcp` | 20 min |
| [Service incidents](../docs/catalog/incidents.mdx) | GitHub | 2 min |
| [USGS earthquakes](../docs/catalog/earthquakes.mdx) | Magnitude 4.5 or higher | 2 min |
| [Weather](../docs/catalog/rain.mdx) | Rain or drizzle in Seattle tomorrow, with at least a 50% chance | 1 hour |
| [New articles](../docs/catalog/articles.mdx) | New posts from an approved RSS feed | 5 min |
| [Web checks](../docs/catalog/web.mdx) | HTTP status or a JSON field on an approved site | 5 min |
| [AI page monitoring](../docs/catalog/decisions.mdx) | A question about one approved page, with a decision model | 5 min |
| [AI prompts](../docs/catalog/decisions.mdx#ask-about-approved-pages) | A model chooses which approved pages to read | 1 hour |
| [Stock alerts](../docs/catalog/stocks.mdx) | A 2% rise in MSFT, using connected US market data | 5 min |
| [Product prices](../docs/catalog/prices.mdx) | A price below 50 USD in a connected catalog | 5 min |
| [X posts](../docs/catalog/x.mdx) | New posts from NASA through the X API | 15 min |

**Service incidents** · `atlassian`, `claude`, `cloudflare`, `discord`, `docker`, `figma`, `github`, `hashicorp`, `netlify`, `npm`, `openai`, `python`, `reddit`, `render`, `supabase`, `vercel`

A rain feed can alert on the first check if the forecast already qualifies. To [catch the first alert](../docs/subscriptions.mdx#catch-the-first-alert), subscribe to the feed name before you create it.

Releases, service incidents, earthquakes, and US weather work on a default server. Your agent’s [MCP tool list](../docs/reference/tools.mdx#discover-tools) shows the other sources your operator has enabled.

## Start a feed

If you’re using an MCP client directly, this [`create_pypi_feed`](../docs/reference/tools.mdx#create_pypi_feed) request checks FastMCP on PyPI every ten minutes.

```json
{
  "name": "fastmcp-releases",
  "package": "fastmcp",
  "every": "10m"
}
```

Subscribe to `feed.event` with `{"feeds":["fastmcp-releases"]}`. The first successful check records existing versions. Later checks report new stable versions. Set `every` to a whole number of minutes, hours, or days from `1m` through `365d`.

To follow [FastMCP on GitHub](../docs/catalog.mdx#configure-a-feed) too, call `create_github_feed` with `{"name":"fastmcp-github","repository":"PrefectHQ/fastmcp","every":"30m"}`. A PyPI upload and a GitHub release can each send a callback for the same version.

## Choose feeds at startup

With [uv](https://docs.astral.sh/uv/getting-started/installation/), you can browse source examples and start the server with selected feeds at their default intervals. For example, `pypi/fastmcp` and its short form [`fastmcp`](fastmcp_releases/) both refer to the FastMCP package. Use `status/github` for service incidents or `earthquakes/2.5` to set a minimum magnitude of 2.5.

```bash
uvx croncierge feeds
uvx croncierge --feed github/astral-sh/uv --feed status/github
```

The server uses each selected source ID as the feed name. For a scoped package like `@modelcontextprotocol/sdk`, use [the npm tool example](../docs/catalog/npm.mdx#subscribe-to-a-package) to choose a local name without `@`.

To follow uv releases, subscribe to `feed.event` with `{"feeds":["github/astral-sh/uv"]}`. To hear only about GitHub incident resolutions, use `{"feeds":["status/github"],"kinds":["resolved"]}`.

An external scheduler can call `get_feed("github/astral-sh/uv")` from the `croncierge` package and [read that source once per run](../docs/feeds.mdx#run-a-single-check). A separate worker can forward selected facts using the `publish` tool. That path sends `message.published`, so subscribers can tell it apart from a server-installed feed.

## Add a feed

You can try a new source in a single Python file. Start with how you learn about a change.

| Source | What to implement |
| --- | --- |
| A site or API checked periodically | [`Feed.poll(cursor)`](../docs/feeds.mdx#write-a-feed). Return a `Batch` with a new cursor and one stable key for each item. |
| An MCP server that supports push | [`MCPFeed.transform(event)`](../docs/feeds.mdx#forward-an-mcp-event). Select the fields to include in a `NamedEvent` or return `None` to skip it. |
| A service that already receives the change | [Call `publish`](../docs/subscriptions.mdx#publish-from-a-service) on a topic. A CI job or verified webhook handler can do this directly. |

For a polling source, start with the [Python example](../docs/feeds.mdx#write-a-feed). Export `feeds` for a fixed instance or `feed_types` with a [`FeedType`](../docs/feeds.mdx#offer-a-configurable-type) to let clients choose settings. Load your file with `--feed-module`. Croncierge schedules the checks in [Dagster](../docs/dagster.mdx) and generates an MCP creation tool for each type.

[Contributions are welcome](../CONTRIBUTING.md#contribute-a-feed). Include a sample subscription and [test what happens on the first check](../docs/feeds.mdx#test-a-feed). A feed for new items skips existing entries. A condition that already matches should alert once.

Anyone with access to a self-hosted server can subscribe to its topics. Only publish data that everyone on that server may see. Keep private feeds on a separate, protected server.
