# OpenAQ MCP

A proof-of-concept MCP server for responsible access to OpenAQ data. It wraps the
official OpenAQ Python SDK, makes every measurement query bounded, caches API
responses, and routes eligible historical raw-data requests to the OpenAQ public
S3 archive.

## Tools

- `find_locations`: discover monitoring locations and sensors.
- `get_latest`: retrieve the latest values for one location.
- `inspect_sensor`: inspect coverage, reporting period, and summary statistics.
- `get_measurements`: retrieve a bounded raw, hourly, daily, monthly, or yearly series.
- `summarize_measurements`: produce hour-of-day, day-of-week, or month-of-year profiles.
- `resolve_parameter`: resolve human pollutant names to OpenAQ IDs and units.
- `compare_locations`: compare 2–5 locations for one parameter and coverage threshold.
- `summarize_available_data`: summarize country or bounded in-country availability.

The server never exposes an arbitrary API request tool. Read
[`docs/responsible-use.md`](docs/responsible-use.md) for its operating rules.

## Development

Python 3.11 or newer is required.

```console
uv sync --extra dev
cp .env.example .env
uv run pytest
uv run ruff check .
```

The normal test suite makes no network requests. Run the opt-in public-archive
smoke test with
`LIVE_OPENAQ_TESTS=1 uv run pytest --no-cov tests/test_live_archive.py`.
Run the bounded live API workflow with
`LIVE_OPENAQ_API_TESTS=1 OPENAQ_API_KEY=... uv run pytest --no-cov tests/test_live_api.py`.

Run the local stdio server:

```console
OPENAQ_API_KEY=... uv run openaq-mcp
```

Example MCP client configuration:

```json
{
  "mcpServers": {
    "openaq": {
      "command": "uv",
      "args": ["--directory", "/path/to/openaq-mcp", "run", "openaq-mcp"],
      "env": { "OPENAQ_API_KEY": "..." }
    }
  }
}
```

## Scope

The POC supports one location and sensor per measurement query. Raw queries up
to 31 days use the API. Longer raw queries that end at least seven days ago use
the public archive, up to one year and 100 MiB. Hourly, daily, monthly, yearly,
and grouped summary queries use bounded API resources. Catalog lookups are
cached for seven days.

## Data attribution

OpenAQ aggregates data from many upstream providers. Tool responses preserve
the location's provider and license metadata. Users remain responsible for the
applicable OpenAQ and upstream-provider terms.
