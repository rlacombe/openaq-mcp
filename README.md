# OpenAQ MCP

![Python](https://img.shields.io/badge/python-3.11+-blue.svg)
![License](https://img.shields.io/badge/license-Apache--2.0-green.svg)
[![AERIS](https://img.shields.io/badge/AERIS-NeurIPS%202026-0f6d66)](https://github.com/rlacombe/aeris)

[OpenAQ](https://openaq.org/) is a nonprofit building an open air-quality data
commons for researchers, developers, and communities around the world. OpenAQ
MCP helps AI agents use that shared resource responsibly. It wraps the official
OpenAQ Python SDK with production transport, rate-limit, and archive safeguards
generalized from [AERIS](https://github.com/rlacombe/aeris), caches repeated
requests and immutable historical S3 manifests, sends historical bulk work and
sparse daily recovery to the public archive, and places firm budgets around
every query.

This repository is an independent proof of concept. OpenAQ has not endorsed or
operated it.

## What an MCP server does

The [Model Context Protocol](https://modelcontextprotocol.io/) lets an
application offer named tools to an AI client. The client discovers each
tool's description and input schema, chooses a tool, and sends structured
arguments. This server executes the request and returns structured data with
provenance, usage, warnings, or a recoverable error.

OpenAQ MCP runs locally over standard input and output. Agents receive a small
set of purpose-built tools instead of unrestricted HTTP access. The same
service layer can be called from ordinary Python code, so researchers can use
its safeguards in notebooks and scripts as well as agent workflows.

## Why this project uses MCP

Instructions alone cannot reliably control API use. Agents may misunderstand
guidance, retry rejected requests, or create expensive request loops. This
project combines three layers:

```text
Markdown guidance
  explains intent and the responsible workflow
        ↓
MCP tools
  present a small, structured agent-facing interface
        ↓
Python service
  enforces caching, routing, query plans, and shared budgets
        ↓
OpenAQ API and public archive
```

Markdown tells an agent how to behave. The MCP interface guides it toward
bounded tasks. The Python service enforces the rules regardless of which model
or client calls it. Keeping enforcement in the reusable library also gives
researchers the same protections when they work without an agent.

## Why responsible access matters

OpenAQ maintains a global air-quality data commons built from years of
observations contributed by many providers. Agents can issue repeated requests
far faster than human users, placing disproportionate load on this shared
nonprofit infrastructure. This server guides them toward efficient access:
discover and inspect before downloading, reuse cached metadata, prefer
server-side aggregates, route historical bulk data to the public archive, and
keep large results outside model context. These safeguards preserve capacity
for researchers and developers across the OpenAQ community.

Agents should use this MCP and follow its
[responsible-use rules](docs/responsible-use.md) when accessing the OpenAQ API
and public archive.

## Guidance for agents

Start with the [agent guide](docs/agent-guide.md). It gives a decision table,
the default discovery-to-analysis sequence, and examples for handling
truncation or policy errors. [The tool reference](docs/tools.md) explains every
tool and the shared response envelope. Repository-aware coding agents should
also read [`AGENTS.md`](AGENTS.md) before changing safeguards or adding tools.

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

1. `plan_query` resolves up to 100 locations and 500 matching sensors, skips
   non-overlapping locations, chooses API and archive segments, and estimates
   shared job costs.
2. `run_query` executes or resumes the saved plan within its budgets
   (synchronously or with `background=true`), checkpoints 30-object archive
   chunks so interrupted S3 runs resume without redownloading, and writes a CSV
   file to a server-managed directory. Use `cancel_query` to stop a running job
   cleanly while keeping completed checkpoints.
3. `inspect_result` retrieves live progress, the saved plan, status,
   provenance, usage, summary statistics, optional bounded CSV previews (up to
   200 rows), and output path without repeating upstream work.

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

The deterministic suite enforces 100% statement coverage across the package.

Documentation:

- [Agent guide](docs/agent-guide.md)
- [Tool reference](docs/tools.md)
- [Responsible-use rules](docs/responsible-use.md)
- [Planned query jobs](docs/query-jobs.md)
- [Package architecture](src/openaq_mcp/README.md)
- [Testing guide](tests/README.md)

## Data attribution

OpenAQ (ROR: [`https://ror.org/03a79pm79`](https://ror.org/03a79pm79))
aggregates observations from many upstream providers. Plans and tool responses
preserve provider and license metadata where OpenAQ supplies it. Users must
retain OpenAQ attribution and follow the terms attached to each upstream
dataset.

## Origin and citation

The production OpenAQ transport, rate-limiting, S3 archive recovery, and
bounded-artifact safeguards in this server are generalized from
[AERIS](https://github.com/rlacombe/aeris) (*Airborne Exposure Research &
Investigation System*; [project page](https://romainlacombe.com/aeris/)),
developed collaboratively by Romain Lacombe, Ziv Lautman, Nadav Efrat, Yougeng
Lu, and Michael P. Snyder.

If you use OpenAQ MCP in research, please cite this software and, where
relevant, the AERIS paper:

```bibtex
@software{lacombe2026openaqmcp,
  title   = {OpenAQ MCP: A Guarded MCP Server for Responsible Access to OpenAQ Data},
  author  = {Lacombe, Romain},
  year    = {2026},
  version = {0.4.0},
  url     = {https://github.com/rlacombe/openaq-mcp}
}

@inproceedings{lacombe2026aeris,
  title     = {Towards Autonomous Environmental Health: AERIS, a Research Agent for Air-Pollution Exposure Assessment},
  author    = {Lacombe, Romain and Lautman, Ziv and Efrat, Nadav and Lu, Yougeng and Snyder, Michael P.},
  booktitle = {NeurIPS 2026 Workshop on GenAI for Health (GenAI4Health)},
  year      = {2026},
  url       = {https://github.com/rlacombe/aeris}
}
```
