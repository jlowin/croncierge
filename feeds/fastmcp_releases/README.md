# FastMCP releases

Ask your agent to let you know when a new version of FastMCP appears on PyPI. The [watcher](../../src/croncierge/releases.py) records existing versions on its first check and checks again every five minutes. A new wheel and source archive for the same version count as one release. Previews and yanked files are excluded.

## Run it inside Croncierge

Start the server with the feed enabled.

```sh
uvx croncierge --feed fastmcp
```

Connect your agent to `http://127.0.0.1:8765/mcp` and ask it to subscribe.

> Subscribe to `fastmcp.released` with `level="minor"`. When a new version arrives, compare it to the FastMCP version in my lockfile and show me the release link.

Use `major` for major releases only, `minor` for minor and major releases, or `all` to include patches. The [event reference](../../docs/feeds.mdx#fastmcp-releases) shows the payload.
