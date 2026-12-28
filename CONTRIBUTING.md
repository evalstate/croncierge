# Contributing to Croncierge

From a checkout, use [uv](https://docs.astral.sh/uv/getting-started/installation/) to run the checks. Croncierge supports Python 3.11 and later. CI runs on 3.14. The lockfile pins FastMCP 4.2.11 and its experimental Events API.

```bash
uv run --locked ruff format --check .
uv run --locked ruff check .
uv run --locked ty check
uv run --locked pytest -q --cov=src --cov-branch
```

`uv run --locked croncierge dev demo` opens a small page in the browser that adds clocks and monitors and shows their events as they arrive. [GitHub Actions](.github/workflows/checks.yml) tests that page in headless Chrome, and with Google Chrome installed the same tests run locally.

```bash
uv run --locked --group browser pytest -q tests/test_demo.py
```

## Preview the docs

The [Mintlify documentation](docs/welcome.mdx) lives in [`docs/`](docs). With Node.js 22.20 or newer installed, start a live preview from the checkout.

```bash
uv run --locked croncierge dev docs
```

Both `dev docs` and `dev demo` accept `--no-open` to print the local URL without opening a browser.

## Contribute a monitor

If you have a source in mind, start with the [list of monitors](monitors/README.md) and the [wheel example](docs/monitors/code.mdx#writing-a-code-monitor). You can try your monitor from a single Python file without editing the broker.

1. Subclass `Monitor`, declare the payload models in `event_models`, and implement `async def poll(self, cursor)`. Return a `Batch` with the new cursor and a stable key for each change. [Test the cursor](docs/testing.mdx#a-code-monitor) with local data, including the first read, a repeat, a change, a failed read, and a restart.
2. Export `monitors` for a fixed source or [`monitor_types`](docs/monitors/code.mdx#configurable-types) for a configurable one. A `MonitorType` pairs a Pydantic settings model with a factory. Croncierge generates an MCP creation tool for each type and a Dagster job for each active polling monitor. Keep credentials and raw upstream responses out of event payloads.
3. Run `uv run --locked croncierge --monitor-module ./wheels.py` with your file. Check the tool and event schemas, then verify that an MCP subscriber receives the expected fields. See the [custom type tests](tests/test_custom_types.py) and [guide tests](tests/test_docs.py) for examples.

Include a short guide with your contribution. Show how to enable the source, subscribe, and recognize a callback. Explain what counts as a change, how often the monitor checks, and what a subscriber could miss during an outage. Mention credentials, rate limits, and costs where applicable.

## Implement a store

The [Store protocol](src/croncierge/storage.py) defines the transaction boundaries. For custom backends, `install` must accept the optional `expected_sources` keyword. Check each supplied `(name, id)` pair inside the same transaction that attaches the monitors. Commit what clocks and monitors send together with their next deadline or cursor, and return it from `take` once. The server gives it to FastMCP. Keep a declared clock’s completion until explicit deletion. See the [SQLite tests](tests/test_broker_store.py) for both cases.

## Rehearse a release

Run [Publish to PyPI](https://github.com/jlowin/croncierge/actions/workflows/publish.yml) manually on the intended commit to check the package without uploading to PyPI. The workflow builds the wheel from the source distribution, checks both packages, and tests the installed CLI, stdio, and monitor catalog outside the checkout. Monitor tests use local fixtures.

## Publish to PyPI

1. Verify [Trusted Publishing](https://docs.pypi.org/trusted-publishers/) for project `croncierge`, repository `jlowin/croncierge`, workflow `publish.yml`, and environment `pypi`. A pending publisher does **not** reserve a name. Check the project on PyPI before the first upload. Only the upload job has permission to request an OIDC token.
2. Merge the version in `pyproject.toml` and updated `uv.lock` into `main`. Check the release commit’s tests and artifacts. Publishing a GitHub release with the matching tag, for example `v0.1.0`, starts the public PyPI upload workflow, even from a private repository. A GitHub prerelease with a matching tag, such as `v0.1.0a1`, uploads too. A tag push or draft does not upload the package.
3. Check that **Upload to PyPI** succeeded. If the workflow fails, inspect the logs and the files already on PyPI before retrying. PyPI does not allow replacing an uploaded file.
4. For each wheel and source archive, check the SHA-256 digest against the built artifact and [verify the attestation](https://docs.pypi.org/attestations/consuming-attestations/) against this repository. Confirm that the publishing workflow and commit match the release. Use the actual filenames on PyPI.

```bash
uvx --isolated pypi-attestations verify pypi \
  --repository https://github.com/jlowin/croncierge pypi:croncierge-0.1.0-py3-none-any.whl
uvx --isolated pypi-attestations verify pypi \
  --repository https://github.com/jlowin/croncierge pypi:croncierge-0.1.0.tar.gz
```

Before recommending installation by package name, start the verified version from an empty directory with `uvx --isolated --from 'croncierge==0.1.0' croncierge` (substitute the release version). Connect an independent MCP client, book and receive a callback, and check the installed [monitors](monitors/README.md) and [topic messages](docs/messages.mdx). Keep development commands such as `dev docs` and `dev demo` tied to the checkout.
