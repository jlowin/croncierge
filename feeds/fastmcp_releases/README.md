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

## Run it in Dagster

Choose this option if you want a run for each release, a record of its publication receipt, or a place to add a step such as checking project compatibility. The [sensor](dagster_feed.py) calls the same `poll` method. Dagster keeps the cursor and launches one job per new version. The job calls the ordinary MCP `publish` tool, so listeners subscribe to `message.published` on `fastmcp-releases`. This path sends all stable releases.

Clone the repository for the sensor code and run the following commands from the repository root. Start a plain server in one terminal. Leave the built-in watcher off so only the sensor checks PyPI.

```sh
uv run --locked croncierge
```

In a second terminal, subscribe with an MCP client or use the FastMCP CLI.

```sh
uv run --locked fastmcp experimental events watch http://127.0.0.1:8765/mcp \
  message.published topic=fastmcp-releases --delivery push
```

In a third terminal, choose a persistent directory for Dagster's sensor state and run history. Use the same directory across restarts.

```sh
export DAGSTER_HOME="$PWD/.croncierge/dagster"
mkdir -p "$DAGSTER_HOME"
```

For the local UI, start Dagster and turn on `check_pypi` under **Automation**. No Dagster+ account is required.

```sh
uv run --locked --with 'dagster-dg-cli==1.13.35' --with 'dagster-webserver==1.13.35' \
  dg dev --host 127.0.0.1 -f feeds/fastmcp_releases/dagster_feed.py
```

For a headless installation, use these two commands instead. The first enables the sensor once. The second runs the daemon in the foreground.

```sh
uv run --locked --with 'dagster==1.13.35' \
  dagster sensor start check_pypi -f feeds/fastmcp_releases/dagster_feed.py
uv run --locked --with 'dagster==1.13.35' \
  dagster-daemon run -f feeds/fastmcp_releases/dagster_feed.py
```

The first tick records a baseline and creates no runs. On a new version, compare the `event_id` on the `publish_release` output with the subscriber’s `eventId`. They identify the same publication. The subscriber gets the version and PyPI URL in `data.context`.

### Try the full path without waiting for a release

```sh
uv run --locked --isolated --with 'dagster==1.13.35' \
  python -m pytest -q feeds/fastmcp_releases
```

The [test](test_dagster_feed.py) supplies three PyPI responses to the sensor. It checks the baseline, a new release, and an unchanged index. It runs the resulting job against a temporary Croncierge server and compares its receipt with the event received by a separate MCP client.

### Operate the publisher

The sensor uses a [Dagster run key](https://dagster.io/docs/guides/automate/sensors) per version. The cursor records what the sensor has requested. If the job fails, inspect that run and re-execute it as needed. Repeating `publish` can create a second message with a different event ID. A consumer that acts once per release should also deduplicate by package and version.

The default publisher connects to an unauthenticated loopback server. For an operator-managed server elsewhere, set `CRONCIERGE_FEED_URL` to its HTTPS MCP endpoint and supply `CRONCIERGE_FEED_TOKEN` through the worker's secret store. Use the token accepted by [your protected server](../../docs/hosting.mdx#protect-access). The standalone token grants access to that whole server. Keep it out of Dagster run configuration and untrusted branches.

For [Dagster+](https://dagster.io/docs/deployment/dagster-plus/deploying-code/adding-project-to-dagster-plus), package the definitions with Croncierge and the matching Dagster runtime, configure a code location and the two environment variables, and enable the sensor in one deployment. The worker needs access to PyPI and to the MCP endpoint. The server must already support `publish`. Subscribers only need access to that server.
