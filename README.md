# OpenAQ MCP

OpenAQ MCP gives AI tools and conventional Python clients a guarded way to use
[OpenAQ](https://openaq.org/) data. It wraps the official OpenAQ Python SDK,
caches repeated requests, sends historical bulk work to the public archive, and
places firm budgets around every query.

This repository is an independent proof of concept. OpenAQ has not endorsed or
operated it.

## What an MCP server does

The [Model Context Protocol](https://modelcontextprotocol.io/) lets an
application offer named tools to an AI client. The client discovers each
tool's description and input schema, chooses a tool, and sends structured
arguments. This server executes the request and returns structured data with
provenance, usage, warnings, or a recoverable error.

OpenAQ MCP runs locally over standard input and output. It does not host a web
service or give a model unrestricted API access. The same service layer can be
called from ordinary Python code, so MCP is an interface rather than a
requirement.

## Why responsible access matters

OpenAQ maintains a shared public resource spanning years of observations from
many providers. An agent can generate expensive repeated requests much faster
than a person. This server makes the efficient path the easy path: discover
first, inspect cost, cache metadata, use server-side aggregates, route suitable
history to the public archive, and keep large results out of chat context.

Read [the responsible-use rules](docs/responsible-use.md) before changing the
budgets or exposing the server to other users.

## Capabilities

Small interactive tools return bounded results inline:

- `find_locations` discovers monitoring locations and sensors.
- `get_latest` retrieves the latest values for one location.
- `inspect_sensor` reports coverage, dates, and summary statistics.
- `get_measurements` retrieves one bounded raw or aggregate series.
- `summarize_measurements` computes bounded temporal profiles.
- `resolve_parameter` maps pollutant names to OpenAQ IDs and units.
- `compare_locations` compares metadata for two to five locations.
- `summarize_available_data` describes geographic availability.

Larger research queries follow a three-step workflow:

1. `plan_query` resolves up to 100 locations and 500 matching sensors, chooses
   API and archive segments, and estimates shared job costs.
2. `run_query` executes the saved plan within its budgets and writes a CSV file
   to a server-managed directory.
3. `inspect_result` retrieves the saved plan, status, provenance, usage, row
   count, and output path without repeating upstream work.

Raw file-backed queries may cover ten years. Long historical segments use the
public archive. A recent segment uses the API, including when one query crosses
the archive freshness boundary. Hourly, daily, monthly, and yearly jobs use the
corresponding bounded API resources. See [query jobs](docs/query-jobs.md) for
the routing and budget model.

## Install and run

Python 3.11 or newer and an [OpenAQ API key](https://explore.openaq.org/) are
required for API-backed tools.

```console
git clone https://github.com/rlacombe/openaq-mcp.git
cd openaq-mcp
uv sync --extra dev
cp .env.example .env
OPENAQ_API_KEY=... uv run openaq-mcp
```

Example MCP client configuration:

```json
{
  "mcpServers": {
    "openaq": {
      "command": "uv",
      "args": ["--directory", "/path/to/openaq-mcp", "run", "openaq-mcp"],
      "env": {
        "OPENAQ_API_KEY": "...",
        "OPENAQ_MCP_RESULT_DIR": "/path/to/openaq-results"
      }
    }
  }
}
```

The default result directory is `~/.cache/openaq-mcp/results`. Set
`OPENAQ_MCP_MAX_ARCHIVE_BYTES` to an integer number of bytes to change the
file-backed job ceiling. The default is 1 GiB and the hard maximum is 5 GiB.

## Use the library without an agent

The service is ordinary synchronous Python:

```python
from openaq_mcp.archive import ArchiveClient
from openaq_mcp.cache import ResponseCache
from openaq_mcp.openaq_adapter import OpenAQAdapter
from openaq_mcp.service import OpenAQService

service = OpenAQService(OpenAQAdapter(ResponseCache()), ArchiveClient())
try:
    result = service.find_locations(iso="FR", parameter_id=2, limit=10)
finally:
    service.close()
```

`OpenAQService.plan_query`, `run_query`, and `inspect_result` expose the same
file-backed workflow used by MCP clients.

## Development and tests

```console
uv run ruff check .
uv run pytest
```

The default suite makes no network requests. Two opt-in tests make small,
bounded live requests:

```console
LIVE_OPENAQ_TESTS=1 uv run pytest --no-cov tests/test_live_archive.py
LIVE_OPENAQ_API_TESTS=1 OPENAQ_API_KEY=... uv run pytest --no-cov tests/test_live_api.py
```

See [the testing guide](tests/README.md) and
[package architecture](src/openaq_mcp/README.md).

## Data attribution

OpenAQ aggregates observations from many upstream providers. Plans and tool
responses preserve provider and license metadata where OpenAQ supplies it.
Users must retain OpenAQ attribution and follow the terms attached to each
upstream dataset.
