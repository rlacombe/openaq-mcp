# Tests

Run the deterministic suite with `uv run pytest`. It uses fake SDK and archive
clients, enforces at least 75% statement coverage, and makes no network calls.
Run `uv run ruff check .` for lint checks.

The two live smoke tests are opt-in:

```console
LIVE_OPENAQ_TESTS=1 uv run pytest --no-cov tests/test_live_archive.py
LIVE_OPENAQ_API_TESTS=1 OPENAQ_API_KEY=... uv run pytest --no-cov tests/test_live_api.py
```

The archive test downloads one small public object. The API test performs a
bounded discovery-to-measurement workflow and requires a valid key. Keep live
tests out of routine CI and avoid running them repeatedly.
