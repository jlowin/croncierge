# Built-in feeds

Croncierge can check these public sources for changes. Choose a source below and open its guide for the MCP tool call, subscription filters, and callback fields.

| Source | ID to pass to `--feed` | Interval |
| --- | --- | --- |
| [PyPI releases](../docs/catalog/pypi.mdx) | `pypi/<package>` | 5 min |
| [FastMCP on PyPI](fastmcp_releases/) | `fastmcp` | 5 min |
| [GitHub releases](../docs/catalog/github.mdx) | `github/<owner>/<repo>` | 20 min |
| [Service incidents](../docs/catalog/incidents.mdx) | `status/<service>` | 2 min |
| [USGS earthquakes](../docs/catalog/earthquakes.mdx) | `earthquakes/4.5` | 2 min |

Use the names below with the corresponding prefix from the table. For example, the source ID for uv releases is `github/astral-sh/uv`.

**GitHub** · `anthropics/claude-code`, `astral-sh/uv`, `cli/cli`, `denoland/deno`, `docker/compose`, `hashicorp/terraform`, `kubernetes/kubernetes`, `microsoft/playwright`, `modelcontextprotocol/python-sdk`

**Service incidents** · `atlassian`, `claude`, `cloudflare`, `discord`, `docker`, `figma`, `github`, `hashicorp`, `netlify`, `npm`, `openai`, `python`, `reddit`, `render`, `supabase`, `vercel`

**PyPI** · `anthropic`, `boto3`, `dagster`, `dbt-core`, `dlt`, `duckdb`, `fastapi`, `google-genai`, `gradio`, `httpx`, `httpx2`, `langchain`, `langgraph`, `litellm`, `mcp`, `numpy`, `openai`, `openai-agents`, `pandas`, `polars`, `prefect`, `pyarrow`, `pydantic`, `pydantic-ai`, `pytest`, `rich`, `ruff`, `sqlalchemy`, `starlette`, `streamlit`, `tiktoken`, `transformers`, `ty`, `typer`, `uvicorn`

## Start a feed

Call [`list_catalog`](../docs/reference/tools.mdx#list_catalog) to find a source on a running server. If a feed already exists, subscribe to its name. Otherwise use [`create_feed`](../docs/reference/tools.mdx#create_feed) with the source ID in `config.source`. All subscribers share the same checks. The first successful check records existing items without announcing them.

You can also use [uv](https://docs.astral.sh/uv/getting-started/installation/) to list sources without contacting them and select feeds at startup.

```bash
uvx croncierge feeds
uvx croncierge --feed github/astral-sh/uv --feed status/github
```

The server uses each selected source ID as the feed name. To follow uv releases, subscribe to `feed.event` with `{"feeds":["github/astral-sh/uv"]}`. To hear only about GitHub incident resolutions, use `{"feeds":["status/github"],"kinds":["resolved"]}`.

An external scheduler can call `get_feed("github/astral-sh/uv")` from the `croncierge` package and [read that source once per run](../docs/feeds.mdx#run-a-single-check). A separate worker can forward selected facts using the `publish` tool. That path sends `message.published`, so subscribers can tell it apart from a server-installed feed.

## Add a feed

| Source | What to implement |
| --- | --- |
| A site or API checked periodically | [`Feed.poll(cursor)`](../docs/feeds.mdx#write-a-feed). Return a `Batch` with a new cursor and one stable key for each item. |
| An MCP server that supports push | [`MCPFeed.transform(event)`](../docs/feeds.mdx#forward-an-mcp-event). Select the fields to include in a `NamedEvent` or return `None` to skip it. |
| A service that already receives the change | [Call `publish`](../docs/subscriptions.mdx#publish-from-a-service) on a topic. A CI job or verified webhook handler can do this directly. |

For a new entry, include the source, how to run it, a sample subscription, and what a subscriber will receive. Use a fixture to show that the first check stays quiet and that the same upstream item does not trigger another announcement on the next check. For a push source, test which fields cross the boundary.

Anyone with access to a self-hosted server can subscribe to its topics. Only publish data that everyone on that server may see. Keep private feeds on a separate, protected server.
