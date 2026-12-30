"""Central limits, validation, and API/archive routing policy."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

MAX_LOCATION_RESULTS = 100
MAX_RADIUS_METERS = 25_000
MAX_INLINE_RESULTS = 500
MAX_RESULT_SAMPLE_ROWS = 200
SHORT_RAW_INTERVAL = timedelta(days=31)
ARCHIVE_FRESHNESS = timedelta(days=7)
MAX_ARCHIVE_INTERVAL = timedelta(days=366)
MAX_ARCHIVE_OBJECTS = 366
MAX_ARCHIVE_BYTES = 100 * 1024 * 1024
ARCHIVE_MAX_OBJECT_BYTES = 20 * 1024 * 1024
ARCHIVE_MAX_DECOMPRESSED_BYTES = 100 * 1024 * 1024
ARCHIVE_RECOVERY_MAX_OBJECTS = 366
ARCHIVE_CHUNK_SIZE = 30
MAX_COMPARISON_LOCATIONS = 5
MAX_COVERAGE_COUNTRIES = 100
MAX_SUMMARY_INTERVAL = timedelta(days=366)
MAX_BULK_LOCATIONS = 100
MAX_BULK_SENSORS = 500
MAX_BULK_INTERVAL = timedelta(days=10 * 366)
# Preserve headroom for other OpenAQ users and unrelated work on the same key.
MAX_BULK_API_REQUESTS = 50
API_CALLS_PER_MINUTE = 50
API_CALLS_PER_HOUR = 2_000
RATE_LIMIT_LOW_HEADROOM = 10
MAX_INTERACTIVE_RETRY_WAIT_SECONDS = 5.0
MAX_API_RETRIES = 3
STALE_DATA_THRESHOLD = timedelta(days=30)
DEFAULT_BULK_ARCHIVE_BYTES = 1024 * 1024 * 1024
MAX_BULK_ARCHIVE_BYTES = 5 * 1024 * 1024 * 1024
MAX_BULK_ARCHIVE_OBJECTS = 5000
MAX_RESOLUTION_INTERVAL = {
    "hour": timedelta(days=366),
    "day": timedelta(days=5 * 366),
    "month": timedelta(days=5 * 366),
    "year": timedelta(days=20 * 366),
}


class Resolution(StrEnum):
    """Scientific resolutions exposed by measurement tools."""

    RAW = "raw"
    HOUR = "hour"
    DAY = "day"
    MONTH = "month"
    YEAR = "year"


class SummaryGroup(StrEnum):
    """Server-side temporal groupings supported by OpenAQ."""

    HOUR_OF_DAY = "hour_of_day"
    DAY_OF_WEEK = "day_of_week"
    MONTH_OF_YEAR = "month_of_year"


class Backend(StrEnum):
    """Upstream data sources selected by the routing policy."""

    API = "openaq-api"
    ARCHIVE = "openaq-s3-archive"


class PolicyError(ValueError):
    """A structured request rejection with agent-readable recovery guidance."""

    def __init__(
        self,
        code: str,
        message: str,
        violated_rule: str,
        suggestions: list[dict[str, str | int]] | None = None,
        *,
        retryable: bool = False,
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.violated_rule = violated_rule
        self.suggestions = suggestions or []
        self.retryable = retryable
        self.retry_after_seconds = retry_after_seconds

    def as_dict(self) -> dict[str, object]:
        """Serialize the rejection for a tool response."""
        payload: dict[str, object] = {
            "code": self.code,
            "message": self.message,
            "violated_rule": self.violated_rule,
            "retryable": self.retryable,
            "suggested_queries": self.suggestions,
        }
        if self.retry_after_seconds is not None:
            payload["retry_after_seconds"] = self.retry_after_seconds
        return payload


@dataclass(frozen=True)
class MeasurementPlan:
    """Routing decision for a bounded inline measurement query."""

    backend: Backend
    start: datetime
    end: datetime
    resolution: Resolution
    max_results: int


@dataclass(frozen=True)
class BulkSegment:
    """One contiguous backend segment of a file-backed query."""

    backend: Backend
    start: datetime
    end: datetime


@dataclass(frozen=True)
class BulkPlanWindow:
    """Validated interval, resolution, and route for a file-backed query."""

    start: datetime
    end: datetime
    resolution: Resolution
    segments: tuple[BulkSegment, ...]


def parse_timestamp(value: str, field: str) -> datetime:
    """Parse a timezone-aware ISO 8601 value and normalize it to UTC."""
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise PolicyError(
            "INVALID_TIMESTAMP",
            f"{field} must be an ISO 8601 timestamp with a timezone.",
            f"{field} is timezone-aware ISO 8601",
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise PolicyError(
            "TIMEZONE_REQUIRED",
            f"{field} must include a timezone, preferably UTC.",
            f"{field} includes a timezone",
        )
    return parsed.astimezone(UTC)


def plan_measurement_query(
    *,
    datetime_from: str,
    datetime_to: str,
    resolution: str,
    max_results: int,
    now: datetime | None = None,
) -> MeasurementPlan:
    """Validate and route a bounded single-sensor inline query."""
    start = parse_timestamp(datetime_from, "datetime_from")
    end = parse_timestamp(datetime_to, "datetime_to")
    if start >= end:
        raise PolicyError(
            "INVALID_INTERVAL",
            "datetime_from must be earlier than datetime_to.",
            "datetime_from < datetime_to",
        )
    if not 1 <= max_results <= MAX_INLINE_RESULTS:
        raise PolicyError(
            "RESULT_LIMIT_EXCEEDED",
            f"max_results must be between 1 and {MAX_INLINE_RESULTS}.",
            f"1 <= max_results <= {MAX_INLINE_RESULTS}",
        )
    try:
        selected_resolution = Resolution(resolution)
    except ValueError as exc:
        raise PolicyError(
            "INVALID_RESOLUTION",
            "resolution must be raw, hour, day, month, or year.",
            "resolution in {raw, hour, day, month, year}",
        ) from exc

    interval = end - start
    if selected_resolution is not Resolution.RAW:
        maximum = MAX_RESOLUTION_INTERVAL[selected_resolution.value]
        if interval > maximum:
            maximum_days = maximum.days
            raise PolicyError(
                "API_INTERVAL_EXCEEDED",
                f"{selected_resolution.value} queries may cover at most {maximum_days} days.",
                f"{selected_resolution.value} interval <= {maximum_days} days",
            )
        return MeasurementPlan(Backend.API, start, end, selected_resolution, max_results)
    if interval <= SHORT_RAW_INTERVAL:
        return MeasurementPlan(Backend.API, start, end, selected_resolution, max_results)

    current = (now or datetime.now(UTC)).astimezone(UTC)
    archive_cutoff = current - ARCHIVE_FRESHNESS
    if end > archive_cutoff:
        split = archive_cutoff.isoformat().replace("+00:00", "Z")
        raise PolicyError(
            "MIXED_BACKEND_INTERVAL",
            "This long raw query crosses the archive freshness boundary. Split it into "
            "historical and recent requests.",
            "long raw queries end before the archive freshness boundary",
            [
                {"datetime_from": datetime_from, "datetime_to": split},
                {"datetime_from": split, "datetime_to": datetime_to},
            ],
        )
    if interval > MAX_ARCHIVE_INTERVAL:
        midpoint = start + MAX_ARCHIVE_INTERVAL
        raise PolicyError(
            "ARCHIVE_INTERVAL_EXCEEDED",
            "Archive requests may cover at most 366 days.",
            "archive interval <= 366 days",
            [
                {
                    "datetime_from": start.isoformat().replace("+00:00", "Z"),
                    "datetime_to": midpoint.isoformat().replace("+00:00", "Z"),
                }
            ],
        )
    return MeasurementPlan(Backend.ARCHIVE, start, end, selected_resolution, max_results)


def plan_bulk_window(
    *,
    datetime_from: str,
    datetime_to: str,
    resolution: str,
    now: datetime | None = None,
) -> BulkPlanWindow:
    """Route a file-backed query, including mixed historical/recent raw intervals."""
    start = parse_timestamp(datetime_from, "datetime_from")
    end = parse_timestamp(datetime_to, "datetime_to")
    if start >= end:
        raise PolicyError(
            "INVALID_INTERVAL",
            "datetime_from must be earlier than datetime_to.",
            "datetime_from < datetime_to",
        )
    try:
        selected_resolution = Resolution(resolution)
    except ValueError as exc:
        raise PolicyError(
            "INVALID_RESOLUTION",
            "resolution must be raw, hour, day, month, or year.",
            "resolution in {raw, hour, day, month, year}",
        ) from exc

    interval = end - start
    if selected_resolution is not Resolution.RAW:
        maximum = MAX_RESOLUTION_INTERVAL[selected_resolution.value]
        if interval > maximum:
            raise PolicyError(
                "API_INTERVAL_EXCEEDED",
                f"{selected_resolution.value} queries may cover at most {maximum.days} days.",
                f"{selected_resolution.value} interval <= {maximum.days} days",
            )
        return BulkPlanWindow(
            start, end, selected_resolution, (BulkSegment(Backend.API, start, end),)
        )

    if interval > MAX_BULK_INTERVAL:
        raise PolicyError(
            "BULK_INTERVAL_EXCEEDED",
            "File-backed raw queries may cover at most ten years.",
            "raw bulk interval <= 3660 days",
        )
    if interval <= SHORT_RAW_INTERVAL:
        segments = (BulkSegment(Backend.API, start, end),)
        return BulkPlanWindow(start, end, selected_resolution, segments)

    cutoff = (now or datetime.now(UTC)).astimezone(UTC) - ARCHIVE_FRESHNESS
    segments: list[BulkSegment] = []
    archive_end = min(end, cutoff)
    if start < archive_end:
        segments.append(BulkSegment(Backend.ARCHIVE, start, archive_end))
    if end > cutoff:
        recent_start = max(start, cutoff)
        if end - recent_start > SHORT_RAW_INTERVAL:
            raise PolicyError(
                "RECENT_RAW_INTERVAL_EXCEEDED",
                "The recent API segment may cover at most 31 days.",
                "recent raw API segment <= 31 days",
            )
        segments.append(BulkSegment(Backend.API, recent_start, end))
    return BulkPlanWindow(start, end, selected_resolution, tuple(segments))


def validate_summary_query(
    *,
    datetime_from: str,
    datetime_to: str,
    group_by: str,
) -> tuple[datetime, datetime, SummaryGroup]:
    """Validate a bounded server-side temporal summary request."""
    start = parse_timestamp(datetime_from, "datetime_from")
    end = parse_timestamp(datetime_to, "datetime_to")
    if start >= end:
        raise PolicyError(
            "INVALID_INTERVAL",
            "datetime_from must be earlier than datetime_to.",
            "datetime_from < datetime_to",
        )
    if end - start > MAX_SUMMARY_INTERVAL:
        raise PolicyError(
            "SUMMARY_INTERVAL_EXCEEDED",
            "Summary queries may cover at most 366 days.",
            "summary interval <= 366 days",
        )
    try:
        selected_group = SummaryGroup(group_by)
    except ValueError as exc:
        raise PolicyError(
            "INVALID_SUMMARY_GROUP",
            "group_by must be hour_of_day, day_of_week, or month_of_year.",
            "group_by in {hour_of_day, day_of_week, month_of_year}",
        ) from exc
    return start, end, selected_group
