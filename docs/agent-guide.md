# Agent guide

Use OpenAQ MCP to answer air-quality questions with the least upstream work
that preserves scientific meaning.

## Choose the right workflow

| Need | Start with | Then |
| --- | --- | --- |
| Translate “PM2.5,” “NO₂,” or another name | `resolve_parameter` | Use the returned parameter ID |
| Find stations in a country or area | `find_locations` | Inspect relevant sensors |
| Check whether a sensor is suitable | `inspect_sensor` | Review dates, units, and coverage |
| Read current values at one location | `get_latest` | Stop after one snapshot |
| Retrieve one small sensor series | `get_measurements` | Narrow if truncated |
| Compare a few known locations | `compare_locations` | Review metadata before data |
| Study temporal patterns | `summarize_measurements` | Use the server-side profile |
| Map where data exist | `summarize_available_data` | Narrow geography before retrieval |
| Export several locations or sensors | `plan_query` | Inspect cost, then `run_query` once |
| Revisit a plan or completed export | `inspect_result` | Read the saved CSV locally |

## Default sequence

1. State the pollutant, geography, interval, and required resolution.
2. Resolve the pollutant to an OpenAQ parameter ID.
3. Discover a bounded set of locations.
4. Inspect candidate sensors and remove unsuitable ones.
5. Choose an inline or planned workflow from the table above.
6. Inspect warnings, truncation, provenance, and usage in every response.
7. Analyze the returned data or saved result without repeating retrieval.
8. Report units, time basis, coverage limits, provider, and attribution.

## Keep queries efficient

Hourly data usually answer questions about daily cycles and short episodes.
Daily data suit seasonal comparisons. Monthly or yearly data suit long trends.
Raw observations are appropriate when the question depends on the original
reporting cadence.

Start with a short interval when sensor behavior is unknown. Use the result to
check timestamps, units, missingness, and measurement frequency. Expand through
`plan_query` after the sample supports the intended analysis.

The `get_latest` tool returns one snapshot per series. Polling it cannot
reconstruct complete history. Use a bounded measurement query for history.

## Respond to limits

- A structured policy error identifies the violated rule. Follow its suggested
  narrower interval or reduce the location set.
- A truncated inline result remains useful as a preview. Create a planned query
  when the analysis needs the complete bounded export.
- A plan reports estimated API requests and archive objects. Reduce scope or
  choose a coarser resolution when those estimates exceed the research need.
- A completed plan is persistent and idempotent. Use `inspect_result` and the
  saved CSV path for later work.
- Missing sensors or coverage are properties of the selected data. Broaden
  discovery carefully instead of issuing repeated measurement calls.

## Example agent task

For “compare daily PM2.5 across selected Paris stations in 2024”:

1. Call `resolve_parameter` for PM2.5.
2. Call `find_locations` with a Paris bounding box and that parameter ID.
3. Inspect candidate sensors.
4. Call `plan_query` with the selected location IDs, parameter ID, 2024
   interval, and `day` resolution.
5. Check the plan's sensor and API-request estimates.
6. Call `run_query` once.
7. Read the CSV, retain provider metadata, and describe coverage limitations.

This workflow uses OpenAQ's daily aggregate resource and keeps the full table
outside the model context.
