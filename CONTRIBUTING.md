# Contributing to Croncierge

From a checkout, use [uv](https://docs.astral.sh/uv/getting-started/installation/) to run the checks. Croncierge supports Python 3.11 and later. CI runs on 3.14. The lockfile pins FastMCP 4.2.11 and its experimental Events API.

```bash
uv run --locked ruff format --check .
uv run --locked ruff check .
uv run --locked ty check
uv run --locked pytest -q --cov=src --cov-branch
```

[GitHub Actions](.github/workflows/checks.yml) also drives the [live demo](docs/quickstart.mdx) in headless Chrome. With Google Chrome installed, run the browser tests locally.

```bash
uv run --locked --group browser pytest -q tests/test_demo.py
```

## Preview the docs

The [Mintlify documentation](docs/welcome.mdx) lives in [`docs/`](docs). With Node.js 22.20 or newer installed, start a live preview from the checkout.

```bash
uv run --locked croncierge dev docs
```

Both `dev docs` and `dev demo` accept `--no-open` to print the local URL without opening a browser.
