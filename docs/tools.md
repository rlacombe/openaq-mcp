# Tool reference

Every tool returns a common envelope:

- `status`: `ok` or `error`.
- `data`: records, saved plan metadata, or result metadata.
- `meta`: pagination or task-specific details.
- `provenance`: source, provider, licenses, attribution, and cache state.
- `usage`: uncached API requests, archive objects, bytes, and rate-limit data.
- `warnings`: scientific or operational cautions.
- `error`: structured rejection details when `status` is `error`.

Tool errors are data. Read the error code, violated rule, and suggested queries
before choosing another call.

## Discovery and metadata

### `resolve_parameter`

Find OpenAQ parameter IDs and units from a human name. Call it once, then reuse
the chosen ID.

### `find_locations`

Find at most 100 locations with exactly one geography: country code, bounding
box, or coordinates plus radius (up to 25,000 m / 25 km). Results include
sensor IDs. Add a parameter ID to avoid discovering irrelevant stations.

### `inspect_sensor`

Verify that a sensor belongs to a location and inspect its reporting dates,
coverage, parameter, unit, and summary. Use it before downloads and comparisons.
Emits a warning if the sensor's latest timestamp is older than 30 days.

### `summarize_available_data`

List countries for a parameter or summarize a bounded sample of locations
inside one country. Provider and instrument counts may describe only the first
100 matching locations.

## Small data tasks

### `get_latest`

Return the latest reported values at one location. It is a snapshot and should
not be polled to reconstruct history. Emits a warning if the location's latest
timestamp is older than 30 days.

### `get_measurements`

Return at most 500 rows for one location and sensor. Supply timezone-aware start
and end timestamps and choose `raw`, `hour`, `day`, `month`, or `year`.
The server chooses the API or public archive. Daily queries send OpenAQ's
documented `date_from`/`date_to` parameters and can recover missing historical
days from the public S3 archive within archive budgets.

### `summarize_measurements`

Use OpenAQ's server-side aggregate for hour of day, day of week, or month of
year. The interval is limited to 366 days.

### `compare_locations`

Compare two to five locations for one parameter using provider, instrument,
license, monitor type, coverage, and sensor summaries. This tool helps select
comparable sensors before measurement retrieval.

## File-backed jobs

### `plan_query`

Resolve all matching sensors for up to 100 known locations. The saved plan
contains backend segments, provenance, warnings, and estimates. Planning reads
location metadata and downloads no measurements. Plans that would exceed 50
uncached API requests are rejected before measurement retrieval.

### `run_query`

Execute or resume one saved plan under its shared API, archive-object, and byte
budgets. The result is a CSV in the managed result directory. Pass
`background=true` for long multi-year archive downloads and poll
`inspect_result` for progress. Repeating this tool for a completed plan returns
the saved result; calling it on a failed or cancelled plan resumes from
completed archive chunk checkpoints without repeating S3 downloads.

### `cancel_query`

Request cancellation of a planned or running background query. Stops cleanly at
the next chunk or API page boundary while preserving completed archive chunk
checkpoints so `run_query` can resume later.

### `inspect_result`

Read a saved plan or completed result by ID, including live `progress` while
running and summary statistics for completed CSVs. Pass `sample_limit` (1 to
200) to preview completed CSV rows without repeating upstream work or exposing
unrestricted filesystem access.
