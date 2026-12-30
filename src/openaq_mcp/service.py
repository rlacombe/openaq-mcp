"""Task-level OpenAQ operations shared by Python callers and MCP tools."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from .archive import ArchiveClient
from .jobs import QueryJobs, ResultStore, _parse_utc, _row_date
from .openaq_adapter import OpenAQAdapter
from .policy import (
    ARCHIVE_FRESHNESS,
    ARCHIVE_RECOVERY_MAX_OBJECTS,
    MAX_ARCHIVE_BYTES,
    MAX_COMPARISON_LOCATIONS,
    MAX_COVERAGE_COUNTRIES,
    MAX_INLINE_RESULTS,
    MAX_LOCATION_RESULTS,
    MAX_RADIUS_METERS,
    RATE_LIMIT_LOW_HEADROOM,
    STALE_DATA_THRESHOLD,
    Backend,
    PolicyError,
    Resolution,
    SummaryGroup,
    plan_measurement_query,
    validate_summary_query,
)


def _results(payload: dict[str, Any]) -> list[dict[str, Any]]:
    results = payload.get("results", [])
    return results if isinstance(results, list) else []


def _first_result(payload: dict[str, Any]) -> dict[str, Any]:
    results = _results(payload)
    if not results:
        raise PolicyError("NOT_FOUND", "The OpenAQ resource was not found.", "resource exists")
    return results[0]


def _provenance(location: dict[str, Any], source: str, cache: str) -> dict[str, Any]:
    return {
        "source": source,
        "provider": location.get("provider"),
        "licenses": location.get("licenses"),
        "attribution": "OpenAQ and the upstream provider identified in this response",
        "cache": cache,
    }


def _rate_limit(payload: dict[str, Any]) -> dict[str, Any]:
    headers = payload.get("headers", {})
    return {
        "limit": headers.get("xRatelimitLimit"),
        "remaining": headers.get("xRatelimitRemaining"),
        "used": headers.get("xRatelimitUsed"),
        "resetSeconds": headers.get("xRatelimitReset"),
    }


def _rate_limit_warnings(rate_limit: dict[str, Any]) -> list[str]:
    remaining = rate_limit.get("remaining")
    if isinstance(remaining, int) and remaining <= RATE_LIMIT_LOW_HEADROOM:
        return [
            f"OpenAQ API rate-limit headroom is low ({remaining} requests remaining); "
            "reuse cached data, choose coarser aggregates, or pause until reset."
        ]
    return []


def _staleness_warning(
    resource_label: str,
    timestamp_field: Any,
    now: datetime | None = None,
) -> list[str]:
    parsed = _parse_utc(timestamp_field)
    if parsed is None:
        return []
    current = (now or datetime.now(UTC)).astimezone(UTC)
    if current - parsed > STALE_DATA_THRESHOLD:
        iso_last = parsed.isoformat().replace("+00:00", "Z")
        return [
            f"This {resource_label}'s latest timestamp ({iso_last}) is older than "
            f"{STALE_DATA_THRESHOLD.days} days; it may be historical or inactive."
        ]
    return []


def _normalize_name(value: str) -> str:
    return "".join(character for character in value.casefold() if character.isalnum())


def _coverage_percent(sensor: dict[str, Any]) -> float | None:
    coverage = sensor.get("coverage") or {}
    value = coverage.get("percentCoverage")
    if value is None:
        value = coverage.get("percentComplete")
    return float(value) if value is not None else None


class OpenAQService:
    """Apply policy, routing, provenance, and usage reporting to OpenAQ tasks.

    Each method returns the common tool-response envelope: `status`, `data`,
    `meta`, `provenance`, `usage`, and `warnings`. Policy violations raise
    :class:`PolicyError`; the MCP transport converts them with
    :func:`error_response`.
    """

    def __init__(
        self,
        api: OpenAQAdapter,
        archive: ArchiveClient,
        result_store: ResultStore | None = None,
    ) -> None:
        self.api = api
        self.archive = archive
        self.jobs = QueryJobs(api, archive, result_store)

    def close(self) -> None:
        """Stop background jobs and close API and archive network clients."""
        self.jobs.close()
        self.api.close()
        self.archive.close()

    def plan_query(
        self,
        *,
        location_ids: list[int],
        parameter_id: int,
        datetime_from: str,
        datetime_to: str,
        resolution: str,
    ) -> dict[str, Any]:
        """Create a persistent, costed plan for a multi-location query."""
        return self.jobs.plan_query(
            location_ids=location_ids,
            parameter_id=parameter_id,
            datetime_from=datetime_from,
            datetime_to=datetime_to,
            resolution=resolution,
        )

    def run_query(self, *, plan_id: str, background: bool = False) -> dict[str, Any]:
        """Run or resume a saved file-backed plan within its shared resource budgets."""
        return self.jobs.run_query(plan_id=plan_id, background=background)

    def cancel_query(self, *, plan_id: str) -> dict[str, Any]:
        """Cancel a planned or running query while preserving completed S3 checkpoints."""
        return self.jobs.cancel_query(plan_id=plan_id)

    def inspect_result(self, *, result_id: str, sample_limit: int = 0) -> dict[str, Any]:
        """Inspect persistent plan or result metadata without upstream access."""
        return self.jobs.inspect_result(result_id=result_id, sample_limit=sample_limit)

    def find_locations(
        self,
        *,
        iso: str | None = None,
        bbox: list[float] | None = None,
        latitude: float | None = None,
        longitude: float | None = None,
        radius_m: int | None = None,
        parameter_id: int | None = None,
        monitor: bool | None = None,
        limit: int = 25,
    ) -> dict[str, Any]:
        """Discover a bounded set of locations using exactly one geography.

        Geography is a country code, bounding box, or point plus radius. Use
        this method before measurement retrieval to obtain valid location and
        sensor IDs.
        """
        selectors = sum(
            [
                iso is not None,
                bbox is not None,
                latitude is not None or longitude is not None or radius_m is not None,
            ]
        )
        if selectors != 1:
            raise PolicyError(
                "GEOGRAPHY_REQUIRED",
                "Provide exactly one geographic selector: iso, bbox, or latitude/longitude/radius.",
                "exactly one geographic selector",
            )
        if not 1 <= limit <= MAX_LOCATION_RESULTS:
            raise PolicyError(
                "LOCATION_LIMIT_EXCEEDED",
                f"limit must be between 1 and {MAX_LOCATION_RESULTS}.",
                f"1 <= limit <= {MAX_LOCATION_RESULTS}",
            )
        bbox_tuple: tuple[float, float, float, float] | None = None
        if bbox is not None:
            if len(bbox) != 4:
                raise PolicyError(
                    "INVALID_BBOX", "bbox must contain four coordinates.", "len(bbox) == 4"
                )
            bbox_tuple = tuple(bbox)  # type: ignore[assignment]
        coordinates = None
        if latitude is not None or longitude is not None or radius_m is not None:
            if latitude is None or longitude is None or radius_m is None:
                raise PolicyError(
                    "INCOMPLETE_RADIUS_SEARCH",
                    "latitude, longitude, and radius_m must be provided together.",
                    "latitude, longitude, and radius_m are all present",
                )
            if not 1 <= radius_m <= MAX_RADIUS_METERS:
                raise PolicyError(
                    "RADIUS_EXCEEDED",
                    f"radius_m must be between 1 and {MAX_RADIUS_METERS} meters (25 km).",
                    f"1 <= radius_m <= {MAX_RADIUS_METERS}",
                    [
                        {
                            "selector": "bbox",
                            "reason": "Use a bounding box or iso code for areas wider than 25 km.",
                        }
                    ],
                )
            coordinates = (latitude, longitude)
        payload, cache_hit = self.api.find_locations(
            iso=iso,
            bbox=bbox_tuple,
            coordinates=coordinates,
            radius=radius_m,
            parameters_id=parameter_id,
            monitor=monitor,
            limit=limit,
        )
        rate_limit = _rate_limit(payload)
        return {
            "status": "ok",
            "data": _results(payload),
            "meta": payload.get("meta", {}),
            "provenance": {
                "source": Backend.API.value,
                "attribution": "OpenAQ and the providers named in each location",
                "cache": "hit" if cache_hit else "miss",
            },
            "usage": {
                "api_requests": 0 if cache_hit else 1,
                "archive_objects": 0,
                "bytes": 0,
                "rate_limit": rate_limit,
            },
            "warnings": _rate_limit_warnings(rate_limit),
        }

    def get_latest(self, location_id: int) -> dict[str, Any]:
        """Return the latest value in each time series at one location."""
        location_payload, location_cache = self.api.get_location(location_id)
        latest_payload, latest_cache = self.api.get_latest(location_id)
        location = _first_result(location_payload)
        rate_limit = _rate_limit(latest_payload)
        warnings = [
            "Latest is the last value in each time series, not an ingestion cursor; polling it "
            "does not guarantee complete coverage."
        ]
        warnings.extend(
            _staleness_warning(
                "location",
                location.get("datetimeLast") or location.get("datetime_last"),
            )
        )
        warnings.extend(_rate_limit_warnings(rate_limit))
        return {
            "status": "ok",
            "data": _results(latest_payload),
            "meta": latest_payload.get("meta", {}),
            "provenance": _provenance(
                location,
                Backend.API.value,
                "hit" if location_cache and latest_cache else "partial-or-miss",
            ),
            "usage": {
                "api_requests": int(not location_cache) + int(not latest_cache),
                "archive_objects": 0,
                "bytes": 0,
                "rate_limit": rate_limit,
            },
            "warnings": warnings,
        }

    def inspect_sensor(self, *, location_id: int, sensor_id: int) -> dict[str, Any]:
        """Return sensor coverage and verify that it belongs to the location."""
        location_payload, location_cache = self.api.get_location(location_id)
        location = _first_result(location_payload)
        if not any(sensor.get("id") == sensor_id for sensor in location.get("sensors") or []):
            raise PolicyError(
                "SENSOR_LOCATION_MISMATCH",
                f"Sensor {sensor_id} does not belong to location {location_id}.",
                "sensor belongs to location",
            )
        sensor_payload, sensor_cache = self.api.get_sensor(sensor_id)
        sensor = _first_result(sensor_payload)
        rate_limit = _rate_limit(sensor_payload)
        warnings = _staleness_warning(
            "sensor",
            sensor.get("datetimeLast") or sensor.get("datetime_last"),
        )
        warnings.extend(_rate_limit_warnings(rate_limit))
        return {
            "status": "ok",
            "data": {
                "location": {
                    "id": location.get("id"),
                    "name": location.get("name"),
                    "timezone": location.get("timezone"),
                    "coordinates": location.get("coordinates"),
                    "isMonitor": location.get("isMonitor"),
                    "provider": location.get("provider"),
                },
                "sensor": sensor,
            },
            "meta": {},
            "provenance": _provenance(
                location,
                Backend.API.value,
                "hit" if location_cache and sensor_cache else "partial-or-miss",
            ),
            "usage": {
                "api_requests": int(not location_cache) + int(not sensor_cache),
                "archive_objects": 0,
                "bytes": 0,
                "rate_limit": rate_limit,
            },
            "warnings": warnings,
        }

    def get_measurements(
        self,
        *,
        location_id: int,
        sensor_id: int,
        datetime_from: str,
        datetime_to: str,
        resolution: str,
        max_results: int = 500,
    ) -> dict[str, Any]:
        """Return one bounded sensor series at an explicit resolution.

        Policy selects the API or public archive. Results stay inline and may
        be truncated; multi-location or complete exports belong in a planned
        file-backed query.
        """
        plan = plan_measurement_query(
            datetime_from=datetime_from,
            datetime_to=datetime_to,
            resolution=resolution,
            max_results=max_results,
        )
        location_payload, location_cache = self.api.get_location(location_id)
        location = _first_result(location_payload)
        sensors = location.get("sensors") or []
        sensor_record = next((sensor for sensor in sensors if sensor.get("id") == sensor_id), None)
        if sensor_record is None:
            raise PolicyError(
                "SENSOR_LOCATION_MISMATCH",
                f"Sensor {sensor_id} does not belong to location {location_id}.",
                "sensor belongs to location",
            )
        parameter_name = (sensor_record.get("parameter") or {}).get("name")

        if plan.backend is Backend.ARCHIVE:
            timezone = location.get("timezone")
            if not timezone:
                raise PolicyError(
                    "TIMEZONE_UNAVAILABLE",
                    "The location timezone is required for archive selection.",
                    "location has an IANA timezone",
                )
            manifest = self.archive.manifest(
                location_id=location_id,
                timezone=timezone,
                start=plan.start,
                end=plan.end,
            )
            rows, downloaded, objects_downloaded, truncated = self.archive.measurements(
                manifest=manifest,
                sensor_id=sensor_id,
                start=plan.start,
                end=plan.end,
                max_results=plan.max_results,
                parameter_name=parameter_name,
            )
            warnings = ["Archive data were filtered locally to the exact UTC interval."]
            if getattr(self.archive, "last_matched_by_parameter", False):
                warnings.append(
                    "Archive rows were matched by pollutant name because historical archive "
                    "sensor IDs differed from the current v3 sensor ID."
                )
            return {
                "status": "ok",
                "data": rows,
                "meta": {"found": None, "returned": len(rows), "truncated": truncated},
                "provenance": _provenance(
                    location,
                    Backend.ARCHIVE.value,
                    "location-hit" if location_cache else "location-miss",
                ),
                "usage": {
                    "api_requests": int(not location_cache),
                    "archive_objects": objects_downloaded,
                    "archive_objects_planned": len(manifest),
                    "bytes": downloaded,
                },
                "warnings": warnings,
            }

        data_name = {
            Resolution.RAW: "measurements",
            Resolution.HOUR: "hours",
            Resolution.DAY: "days",
            Resolution.MONTH: "days",
            Resolution.YEAR: "years",
        }[plan.resolution]
        rollup = "monthly" if plan.resolution is Resolution.MONTH else None
        api_limit = min(plan.max_results + 1, MAX_INLINE_RESULTS + 1)
        payload, measurement_cache = self.api.get_measurements(
            sensor_id=sensor_id,
            data=data_name,
            rollup=rollup,
            datetime_from=plan.start.isoformat(),
            datetime_to=plan.end.isoformat(),
            limit=api_limit,
        )
        rows = _results(payload)
        truncated = len(rows) > plan.max_results
        rows = rows[: plan.max_results]
        rate_limit = _rate_limit(payload)
        warnings = _rate_limit_warnings(rate_limit)
        source = Backend.API.value
        archive_objects = 0
        archive_bytes = 0

        if (
            plan.resolution is Resolution.DAY
            and not truncated
            and parameter_name
            and location.get("timezone")
            and hasattr(self.archive, "daily_means")
        ):
            archive_end = min(plan.end, datetime.now(UTC) - ARCHIVE_FRESHNESS)
            observed_dates = {day for row in rows if (day := _row_date(row)) is not None}
            expected_days = max(1, (archive_end.date() - plan.start.date()).days)
            if plan.start < archive_end and len(observed_dates) < expected_days:
                try:
                    manifest = self.archive.manifest(
                        location_id=location_id,
                        timezone=location["timezone"],
                        start=plan.start,
                        end=archive_end,
                        max_objects=ARCHIVE_RECOVERY_MAX_OBJECTS,
                        max_bytes=MAX_ARCHIVE_BYTES,
                    )
                except PolicyError as exc:
                    warnings.append(f"Skipped S3 daily recovery: {exc.message}")
                    manifest = []
                if manifest:
                    recovered, downloaded, objects = self.archive.daily_means(
                        manifest=manifest,
                        sensor_ids={sensor_id},
                        parameter_name=parameter_name,
                        start=plan.start,
                        end=archive_end,
                        exclude_dates=observed_dates,
                    )
                    archive_bytes = downloaded
                    archive_objects = objects
                    if recovered:
                        had_api_rows = bool(rows)
                        combined = [*rows, *recovered]
                        truncated = len(combined) > plan.max_results
                        rows = combined[: plan.max_results]
                        source = (
                            f"{Backend.API.value}+{Backend.ARCHIVE.value}"
                            if had_api_rows
                            else Backend.ARCHIVE.value
                        )
                        warnings.append(
                            f"Recovered {len(recovered)} missing historical daily mean(s) from "
                            "the OpenAQ public S3 archive."
                        )
                    if getattr(self.archive, "last_matched_by_parameter", False):
                        warnings.append(
                            "Archive rows were matched by pollutant name because historical "
                            "archive sensor IDs differed from the current v3 sensor ID."
                        )

        meta = {**payload.get("meta", {}), "returned": len(rows), "truncated": truncated}
        return {
            "status": "ok",
            "data": rows,
            "meta": meta,
            "provenance": _provenance(
                location,
                source,
                "hit" if location_cache and measurement_cache else "partial-or-miss",
            ),
            "usage": {
                "api_requests": int(not location_cache) + int(not measurement_cache),
                "archive_objects": archive_objects,
                "bytes": archive_bytes,
                "rate_limit": rate_limit,
            },
            "warnings": warnings,
        }

    def summarize_measurements(
        self,
        *,
        location_id: int,
        sensor_id: int,
        datetime_from: str,
        datetime_to: str,
        group_by: str,
    ) -> dict[str, Any]:
        """Request a bounded OpenAQ temporal profile for one sensor."""
        start, end, selected_group = validate_summary_query(
            datetime_from=datetime_from,
            datetime_to=datetime_to,
            group_by=group_by,
        )
        location_payload, location_cache = self.api.get_location(location_id)
        location = _first_result(location_payload)
        if not any(sensor.get("id") == sensor_id for sensor in location.get("sensors") or []):
            raise PolicyError(
                "SENSOR_LOCATION_MISMATCH",
                f"Sensor {sensor_id} does not belong to location {location_id}.",
                "sensor belongs to location",
            )
        data_name, rollup, expected_groups = {
            SummaryGroup.HOUR_OF_DAY: ("hours", "hourofday", 24),
            SummaryGroup.DAY_OF_WEEK: ("hours", "dayofweek", 7),
            SummaryGroup.MONTH_OF_YEAR: ("days", "monthofyear", 12),
        }[selected_group]
        payload, measurement_cache = self.api.get_measurements(
            sensor_id=sensor_id,
            data=data_name,
            rollup=rollup,
            datetime_from=start.isoformat(),
            datetime_to=end.isoformat(),
            limit=expected_groups,
        )
        rows = _results(payload)
        rate_limit = _rate_limit(payload)
        warnings = [
            "This is an OpenAQ server-side aggregate. Inspect coverage before comparing groups."
        ]
        warnings.extend(_rate_limit_warnings(rate_limit))
        return {
            "status": "ok",
            "data": rows,
            "meta": {
                **payload.get("meta", {}),
                "groupBy": selected_group.value,
                "returned": len(rows),
            },
            "provenance": _provenance(
                location,
                Backend.API.value,
                "hit" if location_cache and measurement_cache else "partial-or-miss",
            ),
            "usage": {
                "api_requests": int(not location_cache) + int(not measurement_cache),
                "archive_objects": 0,
                "bytes": 0,
                "rate_limit": rate_limit,
            },
            "warnings": warnings,
        }

    def resolve_parameter(
        self, *, query: str, parameter_type: str | None = None, limit: int = 10
    ) -> dict[str, Any]:
        """Resolve a human parameter name to bounded OpenAQ catalog matches."""
        normalized_query = _normalize_name(query)
        if not normalized_query:
            raise PolicyError(
                "PARAMETER_QUERY_REQUIRED",
                "query must contain a pollutant or meteorological parameter name.",
                "query is non-empty",
            )
        if parameter_type not in {None, "pollutant", "meteorological"}:
            raise PolicyError(
                "INVALID_PARAMETER_TYPE",
                "parameter_type must be pollutant or meteorological.",
                "parameter_type in {pollutant, meteorological}",
            )
        if not 1 <= limit <= 10:
            raise PolicyError(
                "PARAMETER_LIMIT_EXCEEDED", "limit must be between 1 and 10.", "1 <= limit <= 10"
            )
        payload, cache_hit = self.api.list_parameters(parameter_type)
        ranked: list[tuple[int, str, dict[str, Any]]] = []
        for parameter in _results(payload):
            names = [parameter.get("name") or "", parameter.get("displayName") or ""]
            normalized_names = [_normalize_name(name) for name in names]
            if normalized_query in normalized_names:
                rank = 0
            elif any(name.startswith(normalized_query) for name in normalized_names):
                rank = 1
            elif any(normalized_query in name for name in normalized_names):
                rank = 2
            else:
                continue
            ranked.append((rank, normalized_names[0], parameter))
        matches = [item[2] for item in sorted(ranked, key=lambda item: (item[0], item[1]))[:limit]]
        rate_limit = _rate_limit(payload)
        warnings = [] if matches else ["No matching OpenAQ parameter was found."]
        warnings.extend(_rate_limit_warnings(rate_limit))
        return {
            "status": "ok",
            "data": matches,
            "meta": {"returned": len(matches), "query": query},
            "provenance": {
                "source": Backend.API.value,
                "attribution": "OpenAQ parameter catalog",
                "cache": "hit" if cache_hit else "miss",
            },
            "usage": {
                "api_requests": 0 if cache_hit else 1,
                "archive_objects": 0,
                "bytes": 0,
                "rate_limit": rate_limit,
            },
            "warnings": warnings,
        }

    def compare_locations(
        self,
        *,
        location_ids: list[int],
        parameter_id: int,
        minimum_coverage: float | None = None,
    ) -> dict[str, Any]:
        """Compare metadata and coverage for two to five known locations."""
        unique_ids = list(dict.fromkeys(location_ids))
        if not 2 <= len(unique_ids) <= MAX_COMPARISON_LOCATIONS:
            raise PolicyError(
                "COMPARISON_SIZE_INVALID",
                f"Compare between 2 and {MAX_COMPARISON_LOCATIONS} unique locations.",
                f"2 <= unique locations <= {MAX_COMPARISON_LOCATIONS}",
            )
        if minimum_coverage is not None and not 0 <= minimum_coverage <= 100:
            raise PolicyError(
                "INVALID_MINIMUM_COVERAGE",
                "minimum_coverage must be between 0 and 100.",
                "0 <= minimum_coverage <= 100",
            )
        comparisons: list[dict[str, Any]] = []
        api_requests = 0
        cache_hits = 0
        last_payload: dict[str, Any] = {}
        for location_id in unique_ids:
            location_payload, location_cache = self.api.get_location(location_id)
            api_requests += int(not location_cache)
            cache_hits += int(location_cache)
            location = _first_result(location_payload)
            matching = [
                sensor
                for sensor in location.get("sensors") or []
                if (sensor.get("parameter") or {}).get("id") == parameter_id
            ][:3]
            sensor_details: list[dict[str, Any]] = []
            for sensor_base in matching:
                sensor_payload, sensor_cache = self.api.get_sensor(sensor_base["id"])
                api_requests += int(not sensor_cache)
                cache_hits += int(sensor_cache)
                last_payload = sensor_payload
                sensor = _first_result(sensor_payload)
                coverage = _coverage_percent(sensor)
                if minimum_coverage is not None and (
                    coverage is None or coverage < minimum_coverage
                ):
                    continue
                sensor_details.append(sensor)
            comparisons.append(
                {
                    "id": location.get("id"),
                    "name": location.get("name"),
                    "country": location.get("country"),
                    "coordinates": location.get("coordinates"),
                    "timezone": location.get("timezone"),
                    "isMonitor": location.get("isMonitor"),
                    "provider": location.get("provider"),
                    "owner": location.get("owner"),
                    "instruments": location.get("instruments"),
                    "licenses": location.get("licenses"),
                    "sensors": sensor_details,
                }
            )
        rate_limit = _rate_limit(last_payload)
        return {
            "status": "ok",
            "data": comparisons,
            "meta": {"parameterId": parameter_id, "locationsCompared": len(comparisons)},
            "provenance": {
                "source": Backend.API.value,
                "attribution": "OpenAQ and the providers named in each location",
                "cache": f"{cache_hits} cache hits",
            },
            "usage": {
                "api_requests": api_requests,
                "archive_objects": 0,
                "bytes": 0,
                "rate_limit": rate_limit,
            },
            "warnings": _rate_limit_warnings(rate_limit),
        }

    def summarize_available_data(
        self,
        *,
        parameter_id: int,
        iso: str | None = None,
        monitor: bool | None = None,
    ) -> dict[str, Any]:
        """Summarize bounded country or in-country availability for a parameter."""
        if iso is None:
            payload, cache_hit = self.api.list_countries(
                parameters_id=parameter_id,
                limit=MAX_COVERAGE_COUNTRIES,
            )
            rate_limit = _rate_limit(payload)
            return {
                "status": "ok",
                "data": {"countries": _results(payload)},
                "meta": payload.get("meta", {}),
                "provenance": {
                    "source": Backend.API.value,
                    "attribution": "OpenAQ country coverage catalog",
                    "cache": "hit" if cache_hit else "miss",
                },
                "usage": {
                    "api_requests": 0 if cache_hit else 1,
                    "archive_objects": 0,
                    "bytes": 0,
                    "rate_limit": rate_limit,
                },
                "warnings": _rate_limit_warnings(rate_limit),
            }
        payload, cache_hit = self.api.find_locations(
            iso=iso,
            bbox=None,
            coordinates=None,
            radius=None,
            parameters_id=parameter_id,
            monitor=monitor,
            limit=MAX_LOCATION_RESULTS,
        )
        locations = _results(payload)
        providers: dict[str, int] = {}
        instruments: dict[str, int] = {}
        for location in locations:
            provider_name = (location.get("provider") or {}).get("name")
            if provider_name:
                providers[provider_name] = providers.get(provider_name, 0) + 1
            for instrument in location.get("instruments") or []:
                name = instrument.get("name")
                if name:
                    instruments[name] = instruments.get(name, 0) + 1
        rate_limit = _rate_limit(payload)
        warnings = [
            "Provider and instrument counts describe at most the first 100 matching locations."
        ]
        warnings.extend(_rate_limit_warnings(rate_limit))
        return {
            "status": "ok",
            "data": {
                "sampledLocations": len(locations),
                "providers": providers,
                "instruments": instruments,
                "locations": locations[:10],
            },
            "meta": {**payload.get("meta", {}), "parameterId": parameter_id, "iso": iso},
            "provenance": {
                "source": Backend.API.value,
                "attribution": "OpenAQ and the providers named in sampled locations",
                "cache": "hit" if cache_hit else "miss",
            },
            "usage": {
                "api_requests": 0 if cache_hit else 1,
                "archive_objects": 0,
                "bytes": 0,
                "rate_limit": rate_limit,
            },
            "warnings": warnings,
        }


def error_response(error: Exception) -> dict[str, Any]:
    """Convert policy and upstream exceptions into a stable tool envelope."""
    if isinstance(error, PolicyError):
        detail = error.as_dict()
    else:
        reset = getattr(error, "reset", None)
        detail = {
            "code": type(error).__name__.upper(),
            "message": str(error),
            "retryable": False,
            "retry_after_seconds": reset,
        }
    return {
        "status": "error",
        "data": [],
        "meta": {},
        "provenance": {},
        "usage": {"api_requests": None, "archive_objects": 0, "bytes": 0},
        "warnings": [],
        "error": detail,
    }
