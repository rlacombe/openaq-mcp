# Instructions for agents

This repository protects OpenAQ's shared nonprofit infrastructure. Preserve
that purpose in every query and code change.

## Using OpenAQ data

1. Use the MCP tools or `OpenAQService`. Do not construct direct OpenAQ API
   requests.
2. Resolve parameters and discover locations before requesting measurements.
3. Inspect sensor coverage before comparing or downloading time series.
4. Choose the coarsest scientific resolution that answers the question.
5. Use `get_measurements` for one bounded sensor series.
6. Use `plan_query` for several locations, several sensors, complete exports,
   or results that may exceed 500 rows.
7. Read a plan's estimates and warnings before calling `run_query`.
8. Call `inspect_result` to revisit completed work. Do not rerun a completed
   query.
9. Treat `truncated: true` as a prompt to narrow the question or create a
   file-backed plan.
10. Follow structured error suggestions. Do not repeat a rejected call
    unchanged.
11. Use `summarize_measurements` and OpenAQ aggregate resolutions when raw
    observations are unnecessary.
12. Preserve units, timestamps, resolution, provider, license, and attribution
    in every analysis.
13. Keep API keys out of prompts, logs, source files, results, and messages.

See [the agent guide](docs/agent-guide.md) for tool selection and examples.

## Changing this repository

- Keep upstream access behind `OpenAQAdapter` and `ArchiveClient`.
- Put limits and routing decisions in `policy.py`.
- Keep MCP handlers thin; shared behavior belongs in `OpenAQService`.
- Preserve the common response envelope and structured `PolicyError` format.
- Do not add a generic HTTP, URL, SQL, or unrestricted pagination tool.
- Add deterministic tests for every policy or routing change.
- Keep live tests opt-in, bounded, and documented.
- Run `uv run ruff check .` and `uv run pytest` before committing.
- Do not weaken budgets without documenting the operational reason and impact.
