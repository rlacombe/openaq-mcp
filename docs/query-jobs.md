# Planned query jobs

Planned jobs support research queries that span many locations or produce more
rows than an MCP response should carry.

## Workflow

`plan_query` accepts location IDs, one parameter ID, a timezone-aware interval,
and a resolution. It reads cached location metadata, skips locations whose
reported dates cannot overlap the requested interval, selects every matching
sensor, divides the interval into backend segments, applies the job budgets,
and saves a JSON plan. Planning does not download measurements.

One job may make at most 50 uncached API requests. Location metadata used
during planning and measurement pages used during execution share that budget
estimate. This ceiling preserves headroom on an API key shared with other work.
Completed result usage includes both planning and execution requests.

`run_query` accepts the returned plan ID and an optional `background` flag
(`false` by default). It paginates API resources and writes matching rows to a
CSV file. Historical archive objects are listed at year granularity, checked
against the byte budget before download, and processed in 30-object chunks.
Each completed archive chunk is checkpointed atomically under `<id>.chunks/`
so if execution is interrupted or cancelled, calling `run_query` again resumes
from completed checkpoints with zero redundant S3 downloads (while still
counting resumed chunk objects and bytes toward the job's budget). One archive
object serves all matching sensors at that location.

Passing `background=true` starts execution on a single background worker thread
and returns immediately with `status: "running"`. Poll `inspect_result` to
track live `progress` until `status` becomes `"complete"`, `"cancelled"`, or
`"failed"`. Call `cancel_query` to stop a planned or running job cleanly at the
next chunk or page boundary while preserving completed checkpoints for resume.

`inspect_result` reads the saved JSON metadata. Completed results include their
CSV path, row count, compact summary statistics (`columns`, `sources`, date
bounds, value min/max/mean), actual API requests, archive objects, and
compressed bytes. Passing `sample_limit` (1 to 200) returns a bounded preview
of CSV rows inline.

## Routing

- Raw intervals of 31 days or less use the API.
- Longer historical raw intervals use the public archive.
- A long raw interval crossing the seven-day archive freshness boundary becomes
  one archive segment and one recent API segment.
- Hourly, daily, monthly, and yearly resolutions use OpenAQ aggregate resources.
  Daily queries send `date_from`/`date_to` to `/sensors/{id}/days` and recover
  missing historical days from the public S3 archive when within archive
  budgets. Archive reads match current sensor IDs first and fall back to
  pollutant names (with a provenance warning) when historical files retain
  legacy sensor IDs.

The archive byte estimate becomes exact when execution lists the relevant S3
objects. Execution stops before downloading a manifest that would cross the
configured ceiling.

## Files and persistence

The result directory contains `<id>.json` plan metadata, `<id>.csv` completed
data, and temporary `<id>.chunks/` archive checkpoints while a raw archive job
is running, paused, or awaiting resume (removed automatically once `<id>.csv`
completes). Temporary CSV files use the `.csv.tmp` suffix and are removed after
a failed or cancelled execution. Set `OPENAQ_MCP_RESULT_DIR` to place this
state on a suitable volume.

CSV files use these columns: `location_id`, `sensor_id`, `datetime`, `value`,
`parameter`, `units`, `latitude`, `longitude`, and `source`. The JSON plan
retains provider and license metadata for every selected location.

Plans can run synchronously (`background=false`, default) or asynchronously on
a single background worker (`background=true`) with persisted progress and
explicit cancellation via `cancel_query`, using the same plan and result
format.
