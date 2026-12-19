# Contributing to Sorana for Hermes

Use [GitHub issues](https://github.com/drkr-io/sorana-hermes/issues) for bugs and feature requests. For vulnerabilities, follow [SECURITY.md](SECURITY.md) instead. Keep real transcripts, Matrix identifiers, credentials and plugin state out of issues, logs and fixtures.

## Run the checks

Use Python 3.11 or newer and [uv](https://docs.astral.sh/uv/). In your plugin checkout, clone the Python client alongside it if it is not already there. `pyproject.toml` resolves `sorana-client` from this editable sibling checkout, not PyPI.

```sh
git clone https://github.com/drkr-io/sorana-client-python.git ../sorana-client-python
uv sync --locked
uv run ruff format --check .
uv run ruff check .
uv run pytest -q -m "not integration"
```

These are the [CI checks](.github/workflows/check.yml). The tests load the repository as a Hermes directory plugin against [a stub gateway](tests/hermes_stub.py). No running Hermes, Matrix account or speech service is needed.

## Run a simulated call

For changes to call handling, interruption or reconnects, run the integration tests too. With Go installed, clone the engine next to the plugin if needed:

```sh
git clone https://github.com/drkr-io/sorana.git ../sorana
uv run pytest -q -rs -m integration
```

Set `SORANA_ENGINE_DIR` to use another engine checkout, or `SORANA_BIN` to use an absolute path to a prebuilt daemon instead of building with Go. Without a binary or the build prerequisites, these tests skip. Check the skip report.

[The integration tests](tests/test_e2e.py) run a real daemon with fake transport, scripted speech recognition and simulated playback. They exercise the Hermes stub through interruptions, delivery notes, hot reload and gateway restart. They do not test a live Matrix call.

## Open a pull request

Send a [pull request](https://github.com/drkr-io/sorana-hermes/pulls) against `main`. Describe the caller-visible change, link the issue if applicable, and list the checks you ran. Include a regression case for changed behavior. For Hermes compatibility changes, name the version you checked and keep the API checks, stub and README in sync.
