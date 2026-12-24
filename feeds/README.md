# Curated feeds

A feed watches a source once and shares the changes with every interested agent. The server operator chooses the source. Each agent can choose a different subscription.

| Feed | Start the server | Subscribe to |
| --- | --- | --- |
| [FastMCP releases](fastmcp_releases/) | `uvx croncierge --feed fastmcp` | `fastmcp.released` with `level="major"`, `"minor"`, or `"all"` |

The [FastMCP watcher](../src/croncierge/releases.py) ships in the Python package. To [try it with Dagster](../docs/dagster.mdx), run `uv run --locked croncierge dev dagster` from the checkout. Click **Materialize** to check the installed version against PyPI and watch the result arrive over MCP.

## Add a feed

Choose how you learn about a change.

| Source | What to implement |
| --- | --- |
| A site or API you check periodically | [`Feed.poll(cursor)`](../docs/feeds.mdx#write-a-feed). Return a `Batch` with a new cursor and one stable key for each item. |
| An MCP server that supports push | [`MCPFeed.transform(event)`](../docs/feeds.mdx#forward-an-mcp-event). Select the fields to include in a `Message` or return `None` to skip it. |
| A service that already receives the change | [Call `publish`](../docs/subscriptions.mdx#publish-from-a-service) on a topic. A CI job or verified webhook handler can do this directly. |

For a new entry, include the source, how to run it, a sample subscription, and what a subscriber will receive. Use a fixture to show that the first check stays quiet and that the same upstream item does not trigger another announcement on the next check. For a push source, test which fields cross the boundary.

Anyone with access to a self-hosted server can subscribe to its topics. Only publish data that everyone on that server may see. Keep private feeds on a separate, protected server.

## Run your feed in Dagster

Once a feed returns `Message` objects, you can hand the same instance to [Dagster](https://dagster.io/docs/guides/automate/sensors). Use Python 3.11–3.14 and the optional `dagster` extra. For example, to run the [wheel watcher](../docs/feeds.mdx#write-a-feed) from a Dagster project, put `wheels.py` beside this definitions file.

```python
import dagster as dg
from croncierge.dagster import feed_sensor
from wheels import WheelFeed

defs = dg.Definitions(sensors=[feed_sensor(WheelFeed("local-wheels", every=30))])
```

Start a plain Croncierge server for the subscribers and enable `watch_local_wheels` in Dagster. Dagster stores the cursor between checks. Each new wheel starts a separate `publish_message` run. A failed announcement can be retried without republishing every wheel in the batch.

For typed data, [choose what to publish](fastmcp_releases/dagster_feed.py) with a `transform` function that returns a `Message` or `None`. Dagster records the selected message in the run configuration. Use `MCPFeed` inside a long-running broker for upstream push subscriptions.
