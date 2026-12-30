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
and resolution. Point searches reject radii wider than 25 km before sending an
upstream request. Equivalent metadata, API responses, and immutable historical
S3 manifests share a local SQLite cache with expired-row pruning. Only one SDK
request runs at a time over a bounded-timeout transport with server-aware
rate-limit tracking (50 requests/minute and 2,000 requests/hour local headroom,
failing fast with retry timing when waits would stall interactive MCP calls).

Daily API queries send OpenAQ's documented `date_from`/`date_to` parameters to
`/sensors/{id}/days`. When historical daily queries return empty or sparse API
dates before the seven-day archive freshness boundary, missing days are
recovered from the public S3 archive within strict per-object compressed
(20 MiB), decompressed (100 MiB), and job-wide budgets. Archive reads match
current sensor IDs first and fall back to canonical pollutant names with an
explicit provenance warning when historical archive files retain legacy sensor
IDs.

Interactive measurement responses contain at most 500 rows. File-backed jobs
must first create a persistent plan. Planning resolves matching sensors, skips
locations whose reported dates cannot overlap the requested interval, selects
API and archive segments, and estimates work. Execution shares budgets across the whole job, lists S3 at year granularity,
processes archive manifests in 30-object checkpointed chunks (retaining completed
chunks for resume if interrupted or cancelled while still counting them against
job budgets), supports non-blocking background execution (`background=true`)
and explicit cancellation (`cancel_query`), writes rows incrementally to CSV
while recording compact summary statistics, and records actual usage. Completed
plans are idempotent: another `run_query` call returns the saved result, and
`inspect_result` can report live progress or return summary statistics plus a
bounded preview of up to 200 CSV rows.

## Default safeguards

| Safeguard | Default |
| --- | ---: |
| Location discovery results | 100 |
| Point-search radius | 25 km (25,000 m) |
| Inline measurement rows | 500 |
| Completed CSV preview rows (`sample_limit`) | 200 |
| Local API pacing headroom | 50/min, 2,000/hr |
| Interactive rate-limit wait ceiling | 5 s (else fail fast) |
| Planned locations | 100 |
| Resolved sensors per job | 500 |
| Uncached API requests per job | 50 |
| Raw file-backed interval | 10 years |
| Archive objects per job | 5,000 |
| Archive checkpoint chunk size | 30 objects |
| Archive per-object compressed / decompressed cap | 20 MiB / 100 MiB |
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
