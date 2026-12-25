# External feeds

A feed checks a source on its own schedule. You can check FastMCP on PyPI every ten minutes, Dagster on PyPI every three days, and OpenClaw on GitHub every half hour. One MCP subscription can follow all three.

| Source | Source ID | Default interval |
| --- | --- | --- |
| [PyPI releases](../docs/catalog/pypi.mdx) | `pypi/<package>` | 5 min |
| [npm releases](../docs/catalog/npm.mdx) | `npm/<package>` | 10 min |
| [GitHub releases](../docs/catalog/github.mdx) | `github/<owner>/<repo>` | 20 min |
| [Service incidents](../docs/catalog/incidents.mdx) | `status/<service>` | 2 min |
| [USGS earthquakes](../docs/catalog/earthquakes.mdx) | `earthquakes/<magnitude>` | 2 min |

Supply a public project name such as `pypi/requests`, `npm/typescript`, or `github/psf/requests`. The short ID [`fastmcp`](fastmcp_releases/) also works for `pypi/fastmcp`. For USGS, choose a minimum magnitude from 0 through 10 in steps of 0.1, such as `earthquakes/2.5`. The default is `earthquakes/4.5`. For status pages, use one of the names below with the `status/` prefix.

**Service incidents** · `atlassian`, `claude`, `cloudflare`, `discord`, `docker`, `figma`, `github`, `hashicorp`, `netlify`, `npm`, `openai`, `python`, `reddit`, `render`, `supabase`, `vercel`

Operators can also enable [web checks](../docs/catalog/web.mdx) for specific HTTPS origins. These feeds follow HTTP status changes, JSON field values, and additional Statuspage sites. [AI page decisions](../docs/catalog/decisions.mdx) require a separate Python configuration.

## Start a feed

Use [Add feed in the viewer](../docs/inspect.mdx#add-a-feed) to try these sources in a browser. Over MCP, set `type` to `pypi`, `npm`, `github`, `incidents`, or `earthquake`. For example, `incidents` takes `{"service":"github"}` and `earthquake` takes `{"min_magnitude":2.5}` in `config`.

Call [`list_catalog`](../docs/reference/tools.mdx#list_catalog) with a source ID to find feeds already checking it. Reuse a feed with the interval you want or call [`create_feed`](../docs/reference/tools.mdx#create_feed) to create one.

```json
{
  "name": "openclaw-releases",
  "type": "github",
  "config": {
    "repository": "openclaw/openclaw",
    "every": "30m"
  }
}
```

Subscribe to `feed.event` with `{"feeds":["openclaw-releases"]}`. The first successful check records existing releases. Subsequent checks report new ones. Set `every` to a whole number of minutes, hours, or days from `1m` through `365d`. [See more examples](../docs/catalog.mdx).

With [uv](https://docs.astral.sh/uv/getting-started/installation/), you can also browse source examples without contacting them and select feeds at startup.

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

For a new entry, include the source, how to run it, a sample subscription, and what a subscriber will receive. Use a fixture to show that the first check stays quiet and that the same upstream item does not trigger another announcement on the next check. For a push source, test which fields cross the boundary.

Anyone with access to a self-hosted server can subscribe to its topics. Only publish data that everyone on that server may see. Keep private feeds on a separate, protected server.
