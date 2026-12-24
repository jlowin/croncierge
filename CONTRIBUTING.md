# Contributing to Croncierge

From a checkout, use [uv](https://docs.astral.sh/uv/getting-started/installation/) to run the checks. Croncierge supports Python 3.11 and later. CI runs on 3.14. The lockfile pins FastMCP 4.2.11 and its experimental Events API.

```bash
uv run --locked ruff format --check .
uv run --locked ruff check .
uv run --locked ty check
uv run --locked pytest -q --cov=src --cov-branch
```

[GitHub Actions](.github/workflows/checks.yml) also drives the [callback viewer](docs/inspect.mdx) in headless Chrome. With Google Chrome installed, run the browser tests locally.

```bash
uv run --locked --group browser pytest -q tests/test_demo.py
```

## Preview the docs

The [Mintlify documentation](docs/welcome.mdx) lives in [`docs/`](docs). With Node.js 22.20 or newer installed, start a live preview from the checkout.

```bash
uv run --locked croncierge dev docs
```

Both `dev docs` and `dev demo` accept `--no-open` to print the local URL without opening a browser.

## Test the Dagster integration

The [feed adapter](src/croncierge/dagster.py) ships with Croncierge. Only publishers using it need Dagster. On Python 3.11–3.14, run its tests in an isolated environment.

```bash
uv run --locked --isolated --extra dagster python -m pytest -q feeds/fastmcp_releases
```

The tests use a local broker and a controlled PyPI index. Run `uv run --locked croncierge dev dagster` to try the [Dagster walkthrough](docs/dagster.mdx) against the public index. Add `--no-open` to print the asset URL without opening a browser.

## Release to PyPI

Run [Publish to PyPI](https://github.com/jlowin/croncierge/actions/workflows/publish.yml) manually to check the package without publishing it. The workflow builds the wheel from the source distribution, checks both packages, and runs the installed MCP server over stdio outside the checkout.

To publish, merge the version in `pyproject.toml` and the updated `uv.lock` into `main`. Publish a stable GitHub release from that commit with the matching tag, for example `v0.1.0`. This makes the package public on PyPI, even if the repository is private. Tag pushes, drafts, and GitHub prereleases do not publish to PyPI.

[Trusted Publishing](https://docs.pypi.org/trusted-publishers/) identifies `jlowin/croncierge`, workflow `publish.yml`, and environment `pypi`. Only the upload job gets an OIDC token. If any of those names change, update the publisher on PyPI before releasing.
