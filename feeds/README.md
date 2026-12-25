# Curated feeds

A catalog feed checks a public source for changes. All subscribers share each check, even when they use different filters. The first successful check records existing items without announcing them.

To [follow FastMCP releases](../docs/catalog.mdx#follow-fastmcp-releases) from an MCP client, call [`list_catalog`](../docs/reference/tools.mdx#list_catalog) with `{"query":"fastmcp"}`. If the result includes a feed name, subscribe to that feed. If `feed` is null, call `create_feed` with the following arguments.

```json
{"name":"releases","type":"catalog","config":{"source":"fastmcp"}}
```

Subscribe to `feed.event` with `{"feeds":["releases"]}` to receive the version number and PyPI link for each new stable release. Pausing the feed with `update_feed` stops checks for everyone.

The CLI can list available sources without contacting them and enable selected feeds at startup.

```bash
uvx croncierge feeds
uvx croncierge --feed github/astral-sh/uv --feed status/github
```

Call `list_feeds` for configured feed names and `get_feed` for each subscription and payload schema. To follow uv releases, subscribe to `feed.event` with `{"feeds":["github/astral-sh/uv"]}`. To hear only about incident resolutions, use `{"feeds":["status/github"],"kinds":["resolved"]}`.

## Built-in sources

| Source | ID to pass to `--feed` | Interval |
| --- | --- | --- |
| [FastMCP releases](fastmcp_releases/) | `fastmcp` | 5 min |
| PyPI releases | `pypi/<package>` | 5 min |
| GitHub releases | `github/<owner>/<repo>` | 20 min |
| Service incidents | `status/<service>` | 2 min |
| USGS earthquakes | `earthquakes/4.5` | 2 min |

Use the exact names below. The [catalog](../src/croncierge/catalog.py) accepts only these sources.

**GitHub** · `anthropics/claude-code`, `astral-sh/uv`, `cli/cli`, `denoland/deno`, `docker/compose`, `hashicorp/terraform`, `kubernetes/kubernetes`, `microsoft/playwright`, `modelcontextprotocol/python-sdk`

**Service incidents** · `atlassian`, `claude`, `cloudflare`, `discord`, `docker`, `figma`, `github`, `hashicorp`, `netlify`, `npm`, `openai`, `python`, `reddit`, `render`, `supabase`, `vercel`

**PyPI** · `anthropic`, `boto3`, `dagster`, `dbt-core`, `dlt`, `duckdb`, `fastapi`, `google-genai`, `gradio`, `httpx`, `httpx2`, `langchain`, `langgraph`, `litellm`, `mcp`, `numpy`, `openai`, `openai-agents`, `pandas`, `polars`, `prefect`, `pyarrow`, `pydantic`, `pydantic-ai`, `pytest`, `rich`, `ruff`, `sqlalchemy`, `starlette`, `streamlit`, `tiktoken`, `transformers`, `ty`, `typer`, `uvicorn`

An external scheduler can call `get_feed("github/astral-sh/uv")` from the `croncierge` package and [read that source once per run](../docs/feeds.mdx#run-a-single-check). A separate worker can forward selected facts using the `publish` tool. That path sends `message.published`, so subscribers can tell it apart from a server-installed feed.

## Add a feed

| Source | What to implement |
| --- | --- |
| A site or API checked periodically | [`Feed.poll(cursor)`](../docs/feeds.mdx#write-a-feed). Return a `Batch` with a new cursor and one stable key for each item. |
| An MCP server that supports push | [`MCPFeed.transform(event)`](../docs/feeds.mdx#forward-an-mcp-event). Select the fields to include in a `NamedEvent` or return `None` to skip it. |
| A service that already receives the change | [Call `publish`](../docs/subscriptions.mdx#publish-from-a-service) on a topic. A CI job or verified webhook handler can do this directly. |

For a new entry, include the source, how to run it, a sample subscription, and what a subscriber will receive. Use a fixture to show that the first check stays quiet and that the same upstream item does not trigger another announcement on the next check. For a push source, test which fields cross the boundary.

Anyone with access to a self-hosted server can subscribe to its topics. Only publish data that everyone on that server may see. Keep private feeds on a separate, protected server.
