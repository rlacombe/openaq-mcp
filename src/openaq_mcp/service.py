from __future__ import annotations

from typing import Any

from .archive import ArchiveClient
from .openaq_adapter import OpenAQAdapter
from .policy import (
    MAX_INLINE_RESULTS,
    MAX_LOCATION_RESULTS,
    Backend,
    PolicyError,
    Resolution,
    plan_measurement_query,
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


class OpenAQService:
    def __init__(self, api: OpenAQAdapter, archive: ArchiveClient) -> None:
        self.api = api
        self.archive = archive

    def close(self) -> None:
        self.api.close()
        self.archive.close()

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
                "rate_limit": _rate_limit(payload),
            },
            "warnings": [],
        }

    def get_latest(self, location_id: int) -> dict[str, Any]:
        location_payload, location_cache = self.api.get_location(location_id)
        latest_payload, latest_cache = self.api.get_latest(location_id)
        location = _first_result(location_payload)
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
                "rate_limit": _rate_limit(latest_payload),
            },
            "warnings": [
                "Latest is the last value in each time series, not an ingestion cursor; polling it "
                "does not guarantee complete coverage."
            ],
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
        plan = plan_measurement_query(
            datetime_from=datetime_from,
            datetime_to=datetime_to,
            resolution=resolution,
            max_results=max_results,
        )
        location_payload, location_cache = self.api.get_location(location_id)
        location = _first_result(location_payload)
        sensors = location.get("sensors") or []
        if not any(sensor.get("id") == sensor_id for sensor in sensors):
            raise PolicyError(
                "SENSOR_LOCATION_MISMATCH",
                f"Sensor {sensor_id} does not belong to location {location_id}.",
                "sensor belongs to location",
            )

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
                "warnings": ["Archive data were filtered locally to the exact UTC interval."],
            }

        data_name = {
            Resolution.RAW: "measurements",
            Resolution.HOUR: "hours",
            Resolution.DAY: "days",
        }[plan.resolution]
        api_limit = min(plan.max_results + 1, MAX_INLINE_RESULTS + 1)
        payload, measurement_cache = self.api.get_measurements(
            sensor_id=sensor_id,
            data=data_name,
            datetime_from=plan.start.isoformat(),
            datetime_to=plan.end.isoformat(),
            limit=api_limit,
        )
        rows = _results(payload)
        truncated = len(rows) > plan.max_results
        rows = rows[: plan.max_results]
        meta = payload.get("meta", {})
        meta.update({"returned": len(rows), "truncated": truncated})
        return {
            "status": "ok",
            "data": rows,
            "meta": meta,
            "provenance": _provenance(
                location,
                Backend.API.value,
                "hit" if location_cache and measurement_cache else "partial-or-miss",
            ),
            "usage": {
                "api_requests": int(not location_cache) + int(not measurement_cache),
                "archive_objects": 0,
                "bytes": 0,
                "rate_limit": _rate_limit(payload),
            },
            "warnings": [],
        }


def error_response(error: Exception) -> dict[str, Any]:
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
