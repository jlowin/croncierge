# External feeds

Ask an agent [connected to Croncierge](../docs/quickstart.mdx#connect-your-agent) to follow a package, repository, or service.

> Let me know when FastMCP releases a new version on PyPI. Include the version number and a link.

The first check skips existing versions. On later checks, Croncierge sends each new stable release to subscribers. You can [check when the feed last ran](../docs/catalog.mdx#check-a-feed) before the next release. To try it in a browser, choose [Add feed in the viewer](../docs/inspect.mdx#add-a-feed).

| Source | Example | Default interval |
| --- | --- | --- |
| [PyPI releases](../docs/catalog/pypi.mdx) | `fastmcp` | 5 min |
| [npm releases](../docs/catalog/npm.mdx) | `@modelcontextprotocol/sdk` | 10 min |
| [GitHub releases](../docs/catalog/github.mdx) | `PrefectHQ/fastmcp` | 20 min |
| [Service incidents](../docs/catalog/incidents.mdx) | GitHub | 2 min |
| [USGS earthquakes](../docs/catalog/earthquakes.mdx) | Magnitude 4.5 or higher | 2 min |
| [Rain forecasts](../docs/catalog/rain.mdx) | At least a 50% chance of rain tomorrow in Seattle | 1 hour |

**Service incidents** · `atlassian`, `claude`, `cloudflare`, `discord`, `docker`, `figma`, `github`, `hashicorp`, `netlify`, `npm`, `openai`, `python`, `reddit`, `render`, `supabase`, `vercel`

A rain feed can alert on the first check if the forecast already qualifies. To [catch the first alert](../docs/subscriptions.mdx#catch-the-first-alert), subscribe to the feed name before you create it.

Operators can also enable [article feeds](../docs/catalog/articles.mdx) and [web checks](../docs/catalog/web.mdx) for specific HTTPS origins. [AI page monitoring](../docs/catalog/decisions.mdx) requires a configured model and approved sources. Operators can connect sources for [stock alerts](../docs/catalog/stocks.mdx), [product prices](../docs/catalog/prices.mdx), and [X posts](../docs/catalog/x.mdx) separately.

## Start a feed

If you’re using an MCP client directly, this [`create_feed`](../docs/reference/tools.mdx#create_feed) request checks FastMCP on PyPI every ten minutes.

```json
{
  "name": "fastmcp-releases",
  "type": "pypi",
  "config": {
    "package": "fastmcp",
    "every": "10m"
  }
}
```

Subscribe to `feed.event` with `{"feeds":["fastmcp-releases"]}`. The first successful check records existing versions. Later checks report new stable versions. Set `every` to a whole number of minutes, hours, or days from `1m` through `365d`.

To follow [FastMCP on GitHub](../docs/catalog.mdx#configure-a-feed) too, create a `github` feed named `fastmcp-github` with `{"repository":"PrefectHQ/fastmcp","every":"30m"}` in `config`. A PyPI upload and a GitHub release can each send a callback for the same version.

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

| Source | What to implement |
| --- | --- |
| A site or API checked periodically | [`Feed.poll(cursor)`](../docs/feeds.mdx#write-a-feed). Return a `Batch` with a new cursor and one stable key for each item. |
| An MCP server that supports push | [`MCPFeed.transform(event)`](../docs/feeds.mdx#forward-an-mcp-event). Select the fields to include in a `NamedEvent` or return `None` to skip it. |
| A service that already receives the change | [Call `publish`](../docs/subscriptions.mdx#publish-from-a-service) on a topic. A CI job or verified webhook handler can do this directly. |

For a new entry, include the source, how to run it, a sample subscription, and what a subscriber will receive. Use a fixture to test the first check and a repeat check. A feed for new items skips existing entries. A condition that already matches should alert once. For a push source, test which fields cross the boundary.

Anyone with access to a self-hosted server can subscribe to its topics. Only publish data that everyone on that server may see. Keep private feeds on a separate, protected server.
