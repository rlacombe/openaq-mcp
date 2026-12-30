"""Persistent, budgeted multi-location query planning and execution."""

from __future__ import annotations

import csv
import json
import math
import os
import re
import threading
import uuid
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from .archive import ArchiveClient
from .openaq_adapter import OpenAQAdapter
from .policy import (
    ARCHIVE_FRESHNESS,
    DEFAULT_BULK_ARCHIVE_BYTES,
    MAX_BULK_API_REQUESTS,
    MAX_BULK_ARCHIVE_BYTES,
    MAX_BULK_ARCHIVE_OBJECTS,
    MAX_BULK_LOCATIONS,
    MAX_BULK_SENSORS,
    MAX_RESULT_SAMPLE_ROWS,
    Backend,
    PolicyError,
    Resolution,
    plan_bulk_window,
)

PAGE_SIZE = 1000
RESULT_ID = re.compile(r"^[0-9a-f]{32}$")
CSV_FIELDS = [
    "location_id",
    "sensor_id",
    "datetime",
    "value",
    "parameter",
    "units",
    "latitude",
    "longitude",
    "source",
]


def _results(payload: dict[str, Any]) -> list[dict[str, Any]]:
    value = payload.get("results", [])
    return value if isinstance(value, list) else []


def _iso(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _parse_utc(value: Any) -> datetime | None:
    """Parse an OpenAQ timestamp dict or ISO string into UTC."""
    if isinstance(value, dict):
        value = value.get("utc") or value.get("local")
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _row_timestamp(row: dict[str, Any]) -> str | None:
    """Extract a UTC or local timestamp string from API v3 or archive rows."""
    period = row.get("period")
    if isinstance(period, dict):
        dt_from = period.get("datetimeFrom") or period.get("datetime_from")
        if isinstance(dt_from, dict):
            value = dt_from.get("utc") or dt_from.get("local")
            if value:
                return str(value)
        elif isinstance(dt_from, str) and dt_from:
            return dt_from
    dt_value = row.get("datetime") or row.get("date")
    if isinstance(dt_value, dict):
        value = dt_value.get("utc") or dt_value.get("local")
        return str(value) if value else None
    return str(dt_value) if dt_value else None


def _row_date(row: dict[str, Any]) -> date | None:
    parsed = _parse_utc(_row_timestamp(row))
    return parsed.date() if parsed is not None else None


def _row_parameter_and_units(row: dict[str, Any]) -> tuple[Any, Any]:
    parameter = row.get("parameter")
    units = row.get("units")
    if isinstance(parameter, dict):
        units = units or parameter.get("units") or parameter.get("unit")
        parameter = parameter.get("name")
    return parameter, units


def _location_overlaps(location: dict[str, Any], start: datetime, end: datetime) -> bool:
    """Return False when location catalog timestamps prove zero overlap with [start, end)."""
    first = _parse_utc(location.get("datetimeFirst") or location.get("datetime_first"))
    last = _parse_utc(location.get("datetimeLast") or location.get("datetime_last"))
    if first is not None and first >= end:
        return False
    return not (last is not None and last < start)


def _result_root() -> Path:
    configured = os.environ.get("OPENAQ_MCP_RESULT_DIR")
    if configured:
        return Path(configured).expanduser()
    return Path.home() / ".cache/openaq-mcp/results"


def _archive_budget() -> int:
    raw = os.environ.get("OPENAQ_MCP_MAX_ARCHIVE_BYTES")
    value = int(raw) if raw else DEFAULT_BULK_ARCHIVE_BYTES
    if not 1 <= value <= MAX_BULK_ARCHIVE_BYTES:
        raise PolicyError(
            "INVALID_ARCHIVE_BUDGET",
            "OPENAQ_MCP_MAX_ARCHIVE_BYTES must be between 1 byte and 5 GiB.",
            "1 <= archive byte budget <= 5 GiB",
        )
    return value


class ResultStore:
    """Persistent plans and result metadata in one administrator-controlled directory."""

    def __init__(self, root: Path | None = None) -> None:
        """Create the managed directory used for plans and CSV results."""
        self.root = (root or _result_root()).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def _path(self, result_id: str, suffix: str) -> Path:
        if not RESULT_ID.fullmatch(result_id):
            raise PolicyError("INVALID_RESULT_ID", "The result ID is invalid.", "valid result ID")
        return self.root / f"{result_id}{suffix}"

    def create_plan(self, plan: dict[str, Any]) -> dict[str, Any]:
        """Assign an opaque ID, mark a plan ready, and persist it."""
        plan_id = uuid.uuid4().hex
        stored = {**plan, "plan_id": plan_id, "status": "planned"}
        self.write_metadata(plan_id, stored)
        return stored

    def read_metadata(self, result_id: str) -> dict[str, Any]:
        """Read saved plan or result metadata by its validated opaque ID."""
        path = self._path(result_id, ".json")
        if not path.exists():
            raise PolicyError(
                "RESULT_NOT_FOUND", "The plan or result was not found.", "result exists"
            )
        return json.loads(path.read_text(encoding="utf-8"))

    def write_metadata(self, result_id: str, value: dict[str, Any]) -> None:
        """Atomically replace one plan or result metadata document."""
        path = self._path(result_id, ".json")
        temporary = self._path(result_id, ".json.tmp")
        with self._lock:
            temporary.write_text(json.dumps(value, indent=2, sort_keys=True), encoding="utf-8")
            temporary.replace(path)

    def output_path(self, result_id: str) -> Path:
        """Return the managed CSV path for a validated result ID."""
        return self._path(result_id, ".csv")

    def sample_rows(self, result_id: str, limit: int) -> tuple[list[dict[str, str]], bool]:
        """Read up to ``limit`` rows from a completed CSV result safely."""
        path = self.output_path(result_id)
        if not path.exists():
            return [], False
        rows: list[dict[str, str]] = []
        truncated = False
        with path.open("r", encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                if len(rows) >= limit:
                    truncated = True
                    break
                rows.append(dict(row))
        return rows, truncated


class QueryJobs:
    """Plan and run multi-location queries under one shared resource budget."""

    def __init__(
        self,
        api: OpenAQAdapter,
        archive: ArchiveClient,
        store: ResultStore | None = None,
    ) -> None:
        """Bind the cached API, public archive, and persistent result store."""
        self.api = api
        self.archive = archive
        self.store = store or ResultStore()

    def plan_query(
        self,
        *,
        location_ids: list[int],
        parameter_id: int,
        datetime_from: str,
        datetime_to: str,
        resolution: str,
    ) -> dict[str, Any]:
        """Resolve sensors, route the interval, estimate work, and save a plan.

        Planning fetches location metadata but no measurements. Locations whose
        catalog timestamps cannot overlap the requested interval are excluded
        before execution so API and archive budgets are not wasted.
        """
        unique_locations = list(dict.fromkeys(location_ids))
        if not 1 <= len(unique_locations) <= MAX_BULK_LOCATIONS:
            raise PolicyError(
                "BULK_LOCATION_LIMIT_EXCEEDED",
                f"A planned query must contain 1 to {MAX_BULK_LOCATIONS} unique locations.",
                f"1 <= locations <= {MAX_BULK_LOCATIONS}",
            )
        window = plan_bulk_window(
            datetime_from=datetime_from,
            datetime_to=datetime_to,
            resolution=resolution,
        )
        targets: list[dict[str, Any]] = []
        skipped_locations: list[dict[str, Any]] = []
        api_requests = 0
        for location_id in unique_locations:
            payload, cache_hit = self.api.get_location(location_id)
            api_requests += int(not cache_hit)
            locations = _results(payload)
            if not locations:
                raise PolicyError(
                    "NOT_FOUND", f"Location {location_id} was not found.", "location exists"
                )
            location = locations[0]
            if not _location_overlaps(location, window.start, window.end):
                skipped_locations.append(
                    {
                        "location_id": location_id,
                        "reason": "no_temporal_overlap",
                        "datetime_first": location.get("datetimeFirst")
                        or location.get("datetime_first"),
                        "datetime_last": location.get("datetimeLast")
                        or location.get("datetime_last"),
                    }
                )
                continue
            matching_sensors = [
                sensor
                for sensor in location.get("sensors") or []
                if (sensor.get("parameter") or {}).get("id") == parameter_id
            ]
            sensor_ids = [sensor["id"] for sensor in matching_sensors]
            parameter_name = next(
                (
                    (sensor.get("parameter") or {}).get("name")
                    for sensor in matching_sensors
                    if (sensor.get("parameter") or {}).get("name")
                ),
                None,
            )
            if sensor_ids:
                targets.append(
                    {
                        "location_id": location_id,
                        "location_name": location.get("name"),
                        "timezone": location.get("timezone"),
                        "sensor_ids": sensor_ids,
                        "parameter_name": parameter_name,
                        "provider": location.get("provider"),
                        "licenses": location.get("licenses"),
                    }
                )
        sensor_count = sum(len(target["sensor_ids"]) for target in targets)
        if sensor_count == 0:
            raise PolicyError(
                "NO_MATCHING_SENSORS",
                f"The selected locations have no overlapping sensors for parameter {parameter_id}.",
                "at least one matching overlapping sensor",
            )
        if sensor_count > MAX_BULK_SENSORS:
            raise PolicyError(
                "BULK_SENSOR_LIMIT_EXCEEDED",
                f"The query resolves to {sensor_count} sensors; the limit is {MAX_BULK_SENSORS}.",
                f"sensors <= {MAX_BULK_SENSORS}",
            )

        api_measurement_requests = self._estimate_api_requests(window, sensor_count)
        if api_requests + api_measurement_requests > MAX_BULK_API_REQUESTS:
            raise PolicyError(
                "BULK_API_BUDGET_EXCEEDED",
                f"The estimated API work exceeds the {MAX_BULK_API_REQUESTS}-request job budget.",
                f"estimated API requests <= {MAX_BULK_API_REQUESTS}",
            )
        archive_days = sum(
            math.ceil((segment.end - segment.start).total_seconds() / 86400)
            for segment in window.segments
            if segment.backend is Backend.ARCHIVE
        )
        archive_objects = archive_days * len(targets)
        if archive_objects > MAX_BULK_ARCHIVE_OBJECTS:
            raise PolicyError(
                "BULK_ARCHIVE_OBJECT_LIMIT_EXCEEDED",
                f"The query may require {archive_objects} daily archive objects; the limit is "
                f"{MAX_BULK_ARCHIVE_OBJECTS}.",
                f"estimated archive objects <= {MAX_BULK_ARCHIVE_OBJECTS}",
            )
        warnings = [
            "Archive byte size is checked from S3 manifests during execution.",
            "API row counts are estimates; execution stops at the shared request budget.",
        ]
        if skipped_locations:
            warnings.append(
                f"Skipped {len(skipped_locations)} location(s) whose reported dates do not "
                "overlap the requested interval."
            )
        plan = self.store.create_plan(
            {
                "query": {
                    "location_ids": unique_locations,
                    "parameter_id": parameter_id,
                    "datetime_from": _iso(window.start),
                    "datetime_to": _iso(window.end),
                    "resolution": window.resolution.value,
                },
                "targets": targets,
                "skipped_locations": skipped_locations,
                "segments": [
                    {
                        "backend": item.backend.value,
                        "start": _iso(item.start),
                        "end": _iso(item.end),
                    }
                    for item in window.segments
                ],
                "estimate": {
                    "locations_requested": len(unique_locations),
                    "locations_with_data": len(targets),
                    "locations_skipped": len(skipped_locations),
                    "sensors": sensor_count,
                    "api_requests": api_requests + api_measurement_requests,
                    "archive_objects_upper_bound": archive_objects,
                    "archive_bytes_ceiling": _archive_budget(),
                },
                "planning_usage": {"api_requests": api_requests},
                "warnings": warnings,
            }
        )
        return self._response(plan, api_requests=api_requests)

    @staticmethod
    def _estimate_api_requests(window: Any, sensor_count: int) -> int:
        total = 0
        seconds_per_row = {
            Resolution.RAW: 3600,
            Resolution.HOUR: 3600,
            Resolution.DAY: 86400,
            Resolution.MONTH: 28 * 86400,
            Resolution.YEAR: 365 * 86400,
        }[window.resolution]
        for segment in window.segments:
            if segment.backend is Backend.API:
                rows = math.ceil((segment.end - segment.start).total_seconds() / seconds_per_row)
                total += max(1, math.ceil(rows / PAGE_SIZE)) * sensor_count
        return total

    def _recover_daily_archive(
        self,
        *,
        target: dict[str, Any],
        start: datetime,
        end: datetime,
        observed_dates: set[date],
        usage: dict[str, int],
        archive_budget: int,
        emit: Any,
        warnings: list[str],
        now: datetime | None = None,
    ) -> None:
        """Recover missing historical daily means from S3 when `/days` is sparse."""
        if not hasattr(self.archive, "daily_means"):
            return
        timezone = target.get("timezone")
        parameter_name = target.get("parameter_name")
        if not timezone or not parameter_name:
            return
        current = (now or datetime.now(UTC)).astimezone(UTC)
        archive_end = min(end, current - ARCHIVE_FRESHNESS)
        if start >= archive_end:
            return
        expected_days = max(1, (archive_end.date() - start.date()).days)
        if len(observed_dates) >= expected_days:
            return
        remaining_objects = MAX_BULK_ARCHIVE_OBJECTS - usage["archive_objects"]
        remaining_bytes = archive_budget - usage["bytes"]
        if remaining_objects <= 0 or remaining_bytes <= 0:
            return
        try:
            manifest = self.archive.manifest(
                location_id=target["location_id"],
                timezone=timezone,
                start=start,
                end=archive_end,
                max_objects=remaining_objects,
                max_bytes=remaining_bytes,
            )
        except PolicyError as exc:
            warnings.append(
                f"Skipped S3 daily recovery for location {target['location_id']}: {exc.message}"
            )
            return
        if not manifest:
            return
        daily_rows, downloaded, objects = self.archive.daily_means(
            manifest=manifest,
            sensor_ids=set(target["sensor_ids"]),
            parameter_name=parameter_name,
            start=start,
            end=archive_end,
            exclude_dates=observed_dates,
        )
        usage["bytes"] += downloaded
        usage["archive_objects"] += objects
        if daily_rows:
            for row in daily_rows:
                emit(row, Backend.ARCHIVE.value)
            warnings.append(
                f"Recovered {len(daily_rows)} missing historical daily mean(s) for location "
                f"{target['location_id']} from the OpenAQ public S3 archive."
            )
        if getattr(self.archive, "last_matched_by_parameter", False):
            warnings.append(
                f"Archive rows for location {target['location_id']} were matched by pollutant "
                "name because historical archive sensor IDs differed from current v3 sensor IDs."
            )

    def run_query(self, *, plan_id: str) -> dict[str, Any]:
        """Execute one saved plan and write its measurements to managed CSV.

        API request, archive-object, and compressed-byte limits apply across
        the entire job. A completed plan is idempotent and returns its saved
        result on subsequent calls.
        """
        plan = self.store.read_metadata(plan_id)
        if plan.get("status") == "complete":
            return self._response(plan)
        if plan.get("status") != "planned":
            raise PolicyError(
                "PLAN_STATE_INVALID", "The plan cannot be executed.", "plan is planned"
            )
        output = self.store.output_path(plan_id)
        partial = output.with_suffix(".csv.tmp")
        usage = {
            "api_requests": int((plan.get("planning_usage") or {}).get("api_requests", 0)),
            "archive_objects": 0,
            "bytes": 0,
        }
        warnings = list(plan.get("warnings") or [])
        row_count = 0
        value_count = 0
        value_sum = 0.0
        value_min: float | None = None
        value_max: float | None = None
        datetime_min: str | None = None
        datetime_max: str | None = None
        sources_seen: set[str] = set()
        archive_budget = int(plan["estimate"]["archive_bytes_ceiling"])
        resolution = Resolution(plan["query"]["resolution"])
        try:
            with partial.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS)
                writer.writeheader()

                def emit(row: dict[str, Any], source: str) -> None:
                    """Normalize and append one upstream row to the result CSV."""
                    nonlocal row_count, value_count, value_sum, value_min, value_max
                    nonlocal datetime_min, datetime_max
                    coordinates = row.get("coordinates") or {}
                    timestamp = _row_timestamp(row)
                    parameter, units = _row_parameter_and_units(row)
                    raw_value = row.get("value")
                    writer.writerow(
                        {
                            "location_id": row.get("locationId") or row.get("locationsId"),
                            "sensor_id": row.get("sensorsId") or row.get("sensorId"),
                            "datetime": timestamp,
                            "value": raw_value,
                            "parameter": parameter,
                            "units": units,
                            "latitude": coordinates.get("latitude"),
                            "longitude": coordinates.get("longitude"),
                            "source": source,
                        }
                    )
                    row_count += 1
                    sources_seen.add(source)
                    if timestamp:
                        datetime_min = (
                            timestamp if datetime_min is None else min(datetime_min, timestamp)
                        )
                        datetime_max = (
                            timestamp if datetime_max is None else max(datetime_max, timestamp)
                        )
                    if isinstance(raw_value, int | float):
                        numeric = float(raw_value)
                        value_count += 1
                        value_sum += numeric
                        value_min = numeric if value_min is None else min(value_min, numeric)
                        value_max = numeric if value_max is None else max(value_max, numeric)

                for target in plan["targets"]:
                    sensors = set(target["sensor_ids"])
                    for segment in plan["segments"]:
                        start = datetime.fromisoformat(segment["start"].replace("Z", "+00:00"))
                        end = datetime.fromisoformat(segment["end"].replace("Z", "+00:00"))
                        if segment["backend"] == Backend.ARCHIVE.value:
                            timezone = target.get("timezone")
                            if not timezone:
                                raise PolicyError(
                                    "TIMEZONE_UNAVAILABLE",
                                    f"Location {target['location_id']} has no archive timezone.",
                                    "location has an IANA timezone",
                                )
                            remaining = archive_budget - usage["bytes"]
                            manifest = self.archive.manifest(
                                location_id=target["location_id"],
                                timezone=timezone,
                                start=start,
                                end=end,
                                max_objects=MAX_BULK_ARCHIVE_OBJECTS - usage["archive_objects"],
                                max_bytes=remaining,
                            )
                            downloaded, objects, _ = self.archive.measurements_for_sensors(
                                manifest=manifest,
                                sensor_ids=sensors,
                                start=start,
                                end=end,
                                emit=lambda row: emit(row, Backend.ARCHIVE.value),
                                parameter_name=target.get("parameter_name"),
                            )
                            usage["bytes"] += downloaded
                            usage["archive_objects"] += objects
                            if getattr(self.archive, "last_matched_by_parameter", False):
                                warnings.append(
                                    f"Archive rows for location {target['location_id']} were "
                                    "matched by pollutant name because historical archive sensor "
                                    "IDs differed from current v3 sensor IDs."
                                )
                        else:
                            observed_dates: set[date] = set()
                            for sensor_id in sensors:
                                page = 1
                                while True:
                                    if usage["api_requests"] >= MAX_BULK_API_REQUESTS:
                                        raise PolicyError(
                                            "BULK_API_BUDGET_EXCEEDED",
                                            "Execution reached the "
                                            f"{MAX_BULK_API_REQUESTS}-request API budget.",
                                            f"API requests <= {MAX_BULK_API_REQUESTS}",
                                        )
                                    data_name = {
                                        Resolution.RAW: "measurements",
                                        Resolution.HOUR: "hours",
                                        Resolution.DAY: "days",
                                        Resolution.MONTH: "days",
                                        Resolution.YEAR: "years",
                                    }[resolution]
                                    payload, cache_hit = self.api.get_measurements(
                                        sensor_id=sensor_id,
                                        data=data_name,
                                        rollup=(
                                            "monthly" if resolution is Resolution.MONTH else None
                                        ),
                                        datetime_from=segment["start"],
                                        datetime_to=segment["end"],
                                        limit=PAGE_SIZE,
                                        page=page,
                                    )
                                    usage["api_requests"] += int(not cache_hit)
                                    rows = _results(payload)
                                    for row in rows:
                                        row.setdefault("locationId", target["location_id"])
                                        row.setdefault("sensorsId", sensor_id)
                                        emit(row, Backend.API.value)
                                        day = _row_date(row)
                                        if day is not None:
                                            observed_dates.add(day)
                                    found = (payload.get("meta") or {}).get("found")
                                    exhausted = found is not None and page * PAGE_SIZE >= found
                                    if len(rows) < PAGE_SIZE or exhausted:
                                        break
                                    page += 1
                            if resolution is Resolution.DAY:
                                self._recover_daily_archive(
                                    target=target,
                                    start=start,
                                    end=end,
                                    observed_dates=observed_dates,
                                    usage=usage,
                                    archive_budget=archive_budget,
                                    emit=emit,
                                    warnings=warnings,
                                )
            partial.replace(output)
        except Exception:
            if partial.exists():
                partial.unlink()
            raise

        summary = {
            "columns": CSV_FIELDS,
            "sources": sorted(sources_seen),
            "datetime_min": datetime_min,
            "datetime_max": datetime_max,
            "value_count": value_count,
            "value_min": value_min,
            "value_max": value_max,
            "value_mean": (value_sum / value_count) if value_count else None,
        }
        complete = {
            **plan,
            "status": "complete",
            "result_id": plan_id,
            "output": {"format": "csv", "path": str(output), "rows": row_count, "summary": summary},
            "usage": usage,
            "warnings": warnings,
        }
        self.store.write_metadata(plan_id, complete)
        return self._response(complete, **usage)

    def inspect_result(self, *, result_id: str, sample_limit: int = 0) -> dict[str, Any]:
        """Return saved plan or result state and optional bounded CSV preview rows."""
        if not 0 <= sample_limit <= MAX_RESULT_SAMPLE_ROWS:
            raise PolicyError(
                "SAMPLE_LIMIT_EXCEEDED",
                f"sample_limit must be between 0 and {MAX_RESULT_SAMPLE_ROWS}.",
                f"0 <= sample_limit <= {MAX_RESULT_SAMPLE_ROWS}",
            )
        record = self.store.read_metadata(result_id)
        if sample_limit > 0 and record.get("status") == "complete":
            sample_rows, truncated = self.store.sample_rows(result_id, sample_limit)
            record = {
                **record,
                "sample_rows": sample_rows,
                "sample_truncated": truncated,
            }
        return self._response(record)

    @staticmethod
    def _response(data: dict[str, Any], **usage: int) -> dict[str, Any]:
        return {
            "status": "ok",
            "data": data,
            "meta": {},
            "provenance": {
                "attribution": "OpenAQ and the upstream providers named in the plan",
                "licenses": [target.get("licenses") for target in data.get("targets", [])],
            },
            "usage": {
                "api_requests": usage.get("api_requests", 0),
                "archive_objects": usage.get("archive_objects", 0),
                "bytes": usage.get("bytes", 0),
            },
            "warnings": data.get("warnings", []),
        }
