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

## Contribute a feed

Browse [the catalog](feeds/README.md). For a new public source, describe what counts as a change, what its upstream retains, and how often callers may check it. Keep upstream credentials and raw bodies out of event payloads. Use local fixtures to cover the first check, unchanged data, a new item, a retry and a restart. Check that the receiving client can distinguish the event from a topic message with the same name.

## Implement a store

The [Store protocol](src/croncierge/storage.py) defines the transaction boundaries. For custom backends, `install` must accept the optional `expected_sources` keyword. Check each supplied `(name, id)` pair inside the same transaction that attaches the feeds. Keep a declared clock’s completion until explicit deletion, even after its event history expires. See the [SQLite tests](tests/test_broker_store.py) for both cases.

## Rehearse a release

Run [Publish to PyPI](https://github.com/jlowin/croncierge/actions/workflows/publish.yml) manually on the intended commit to check the package without uploading to PyPI. The workflow builds the wheel from the source distribution, checks both packages, and tests the installed CLI, stdio, and feed catalog outside the checkout. Feed tests use local fixtures.

## Publish to PyPI

1. Verify [Trusted Publishing](https://docs.pypi.org/trusted-publishers/) for project `croncierge`, repository `jlowin/croncierge`, workflow `publish.yml`, and environment `pypi`. A pending publisher does **not** reserve a name. Check the project on PyPI before the first upload. Only the upload job has permission to request an OIDC token.
2. Merge the version in `pyproject.toml` and updated `uv.lock` into `main`. Check the release commit’s tests and artifacts. Publishing a stable GitHub release with the matching tag, for example `v0.1.0`, starts the public PyPI upload workflow, even from a private repository. A tag push, draft, or GitHub prerelease does not upload the package.
3. Check that **Upload to PyPI** succeeded. If the workflow fails, inspect the logs and the files already on PyPI before retrying. PyPI does not allow replacing an uploaded file.
4. For each wheel and source archive, check the SHA-256 digest against the built artifact and [verify the attestation](https://docs.pypi.org/attestations/consuming-attestations/) against this repository. Confirm that the publishing workflow and commit match the release. Use the actual filenames on PyPI.

```bash
uvx --isolated pypi-attestations verify pypi \
  --repository https://github.com/jlowin/croncierge pypi:croncierge-0.1.0-py3-none-any.whl
uvx --isolated pypi-attestations verify pypi \
  --repository https://github.com/jlowin/croncierge pypi:croncierge-0.1.0.tar.gz
```

Before recommending installation by package name, start the verified version from an empty directory with `uvx --isolated --from 'croncierge==0.1.0' croncierge` (substitute the release version). Connect an independent MCP client, book and receive a callback, and check the installed [feeds](feeds/README.md) and [topic messages](docs/subscriptions.mdx#receive-a-message). Keep development commands such as `dev docs` and `dev demo` tied to the checkout.
