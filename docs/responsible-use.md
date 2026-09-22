# Responsible OpenAQ data access

OpenAQ is a shared public resource. This server minimizes upstream API work
while preserving the scientific meaning of each request.

1. Discover locations and sensors before requesting measurements.
2. Bound every measurement query by location, sensor, start, end, and resolution.
3. Inspect sensor coverage before retrieving a large series.
4. Request the coarsest resolution that answers the research question.
5. Preserve the requested resolution. Raw, hourly, daily, monthly, and yearly data differ.
6. Use OpenAQ's server-side summaries instead of downloading raw data to reproduce them.
7. Use the public archive for eligible bulk historical raw data.
8. Start with a small interval and inspect coverage, units, and missingness.
9. Reuse cached results and avoid repeated equivalent requests.
10. Run one upstream API request at a time.
11. Stop when a bounded result answers the question.
12. Retain OpenAQ and upstream-provider attribution and license metadata.
13. Narrow rejected queries instead of repeating them unchanged.
14. Keep API keys out of prompts, logs, source files, and tool results.

## POC limits

- Location results: 100
- Measurement results returned inline: 500
- Short raw API interval: 31 days
- Archive freshness buffer: 7 days
- Archive interval: 366 days
- Archive objects: 366
- Archive compressed bytes: 100 MiB
- Summary interval: 366 days
- Compared locations: 5
- Parameter matches: 10
- Hourly API interval: 366 days
- Daily and monthly API interval: 1,830 days
- Yearly API interval: 7,320 days

These are project safeguards, not OpenAQ platform limits.
