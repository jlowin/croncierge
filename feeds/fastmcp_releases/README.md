# FastMCP releases

The [FastMCP feed](../../src/croncierge/releases.py) tracks stable releases on PyPI. Its first check records the existing versions. By default, it checks every five minutes and emits one `pypi.release` event for each new stable version, even if PyPI lists several distributions for that version. The feed ignores prereleases and yanked files.

## Configuration

Start the server with the feed enabled.

```sh
uvx croncierge --feed fastmcp
```

An MCP client connected to `http://127.0.0.1:8765/mcp` can subscribe to `feed.event` with the following arguments for major and minor releases.

```json
{"feeds":["fastmcp"],"kinds":["major","minor"]}
```

Omitting `kinds` includes patch releases. The event’s `data.payload` contains the project, version, release kind, publication time, and PyPI URL. The [PyPI guide](../../docs/catalog/pypi.mdx#subscribe-to-a-package) shows how to start the same feed through MCP.
