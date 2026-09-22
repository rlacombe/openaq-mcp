# Responsible OpenAQ data access

OpenAQ is a shared public resource. This server minimizes upstream API work
while preserving the scientific meaning of each request.

1. Discover locations and sensors before requesting measurements.
2. Bound every measurement query by location, sensor, start, end, and resolution.
3. Request the coarsest resolution that answers the research question.
4. Preserve the requested resolution. Raw, hourly, and daily data are distinct.
5. Use the public archive for eligible bulk historical raw data.
6. Start with a small interval and inspect coverage, units, and missingness.
7. Reuse cached results and avoid repeated equivalent requests.
8. Run one upstream API request at a time.
9. Stop when a bounded result answers the question.
10. Retain OpenAQ and upstream-provider attribution and license metadata.
11. Narrow rejected queries instead of repeating them unchanged.
12. Keep API keys out of prompts, logs, source files, and tool results.

## POC limits

- Location results: 100
- Measurement results returned inline: 500
- Short raw API interval: 31 days
- Archive freshness buffer: 7 days
- Archive interval: 366 days
- Archive objects: 366
- Archive compressed bytes: 100 MiB

These are project safeguards, not OpenAQ platform limits.

