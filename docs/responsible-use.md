# Responsible OpenAQ data access

OpenAQ is a shared public resource. Agents should use the least upstream work
that can answer a research question and preserve the meaning and provenance of
the data.

## Rules for agents

1. Discover locations and resolve parameters before requesting measurements.
2. Inspect sensor coverage, units, dates, and missingness before a large job.
3. Request the coarsest resolution that answers the question.
4. Use `plan_query` for work spanning several locations or sensors.
5. Read the plan's request, object, and byte estimates before execution.
6. Run each plan once. Use `inspect_result` to revisit its state and output.
7. Use the public archive for eligible historical raw data.
8. Use OpenAQ aggregates instead of rebuilding them from raw observations.
9. Keep large tables in result files. Return previews and summaries inline.
10. Reuse cached responses and saved results.
11. Narrow a rejected query. Do not repeat it unchanged.
12. Preserve timestamps, units, resolution, provider, license, and attribution.
13. Keep API keys out of prompts, logs, source files, and tool results.

## How the server enforces these rules

The server exposes task-level operations instead of an arbitrary HTTP request
tool. Every measurement operation requires explicit geography, time, parameter,
and resolution. Equivalent metadata and API responses share a local cache.
Only one SDK request runs at a time.

Interactive measurement responses contain at most 500 rows. File-backed jobs
must first create a persistent plan. Planning resolves the exact sensors,
selects API and archive segments, and estimates work. Execution shares budgets
across the whole job, downloads each archive object once per location, writes
rows incrementally to CSV, and records actual usage. Completed plans are
idempotent: another `run_query` call returns the saved result.

## Default safeguards

| Safeguard | Default |
| --- | ---: |
| Location discovery results | 100 |
| Inline measurement rows | 500 |
| Planned locations | 100 |
| Resolved sensors per job | 500 |
| Uncached API requests per job | 50 |
| Raw file-backed interval | 10 years |
| Archive objects per job | 5,000 |
| Archive compressed bytes per job | 1 GiB |
| Configurable archive hard maximum | 5 GiB |
| Short raw API interval | 31 days |
| Archive freshness buffer | 7 days |
| Grouped summary interval | 366 days |
| Hourly API interval | 366 days |
| Daily and monthly API interval | 1,830 days |
| Yearly API interval | 7,320 days |

These safeguards belong to this project. OpenAQ may publish different platform
limits. Deployers should review both sets of limits and choose a lower local
budget when several users share one API key or result volume.

The 50-request job ceiling preserves capacity for other users and unrelated
work on the same key. Cached responses do not count as upstream requests.
Archive-backed work has separate object and byte budgets.

## Operational guidance

Keep the MCP process local or place it behind authenticated access. Give each
deployment its own result directory and API key. Monitor API usage, archive
bytes, cache growth, and result-disk capacity. Clean old result files according
to the deployment's retention policy. The server does not delete completed
results automatically.

Review routing thresholds with OpenAQ before operating this software as a
shared service. OpenAQ should also review attribution language, archive layout
assumptions, cache lifetimes, and concurrency policy.
