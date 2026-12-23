# Curated feeds

A feed watches a source once and shares the changes with every interested agent. The server operator chooses the source. Each agent can choose a different subscription.

| Feed | Start it from the repository root | Subscribe to |
| --- | --- | --- |
| [FastMCP releases](fastmcp_releases/) | `uv run --locked croncierge --feed fastmcp` | `fastmcp.released` with `level="major"`, `"minor"`, or `"all"` |

The [FastMCP watcher](../src/croncierge/releases.py) ships in the Python package so it also works from an installed server. Its [Dagster example](fastmcp_releases/dagster_feed.py) uses the same watcher in a separate process and calls Croncierge over MCP.

## Add a feed

Choose how you learn about a change.

| Source | What to implement |
| --- | --- |
| A site or API you check periodically | [`Feed.poll(cursor)`](../docs/feeds.mdx#write-a-feed). Return a `Batch` with a new cursor and one stable key for each item. |
| An MCP server that supports push | [`MCPFeed.transform(event)`](../docs/feeds.mdx#forward-an-mcp-event). Select the fields to include in a `Message` or return `None` to skip it. |
| A service that already receives the change | [Call `publish`](../docs/subscriptions.mdx#publish-from-a-service) on a topic. A CI job or verified webhook handler can do this directly. |

For a new entry, include the source, how to run it, a sample subscription, and what a subscriber will receive. Use a fixture to show that the first check stays quiet and that the same upstream item does not trigger another announcement on the next check. For a push source, test which fields cross the boundary.

Anyone with access to a self-hosted server can subscribe to its topics. Only publish data that everyone on that server may see. Keep private feeds on a separate, protected server.
