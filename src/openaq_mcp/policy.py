from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

MAX_LOCATION_RESULTS = 100
MAX_INLINE_RESULTS = 500
SHORT_RAW_INTERVAL = timedelta(days=31)
ARCHIVE_FRESHNESS = timedelta(days=7)
MAX_ARCHIVE_INTERVAL = timedelta(days=366)
MAX_ARCHIVE_OBJECTS = 366
MAX_ARCHIVE_BYTES = 100 * 1024 * 1024


class Resolution(StrEnum):
    RAW = "raw"
    HOUR = "hour"
    DAY = "day"


class Backend(StrEnum):
    API = "openaq-api"
    ARCHIVE = "openaq-s3-archive"


class PolicyError(ValueError):
    def __init__(
        self,
        code: str,
        message: str,
        violated_rule: str,
        suggestions: list[dict[str, str | int]] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.violated_rule = violated_rule
        self.suggestions = suggestions or []

    def as_dict(self) -> dict[str, object]:
        return {
            "code": self.code,
            "message": self.message,
            "violated_rule": self.violated_rule,
            "retryable": False,
            "suggested_queries": self.suggestions,
        }


@dataclass(frozen=True)
class MeasurementPlan:
    backend: Backend
    start: datetime
    end: datetime
    resolution: Resolution
    max_results: int


def parse_timestamp(value: str, field: str) -> datetime:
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
            "resolution must be raw, hour, or day.",
            "resolution in {raw, hour, day}",
        ) from exc

    interval = end - start
    if selected_resolution is not Resolution.RAW or interval <= SHORT_RAW_INTERVAL:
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

