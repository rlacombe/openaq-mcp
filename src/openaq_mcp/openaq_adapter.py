"""Cached, serialized access to the official synchronous OpenAQ Python SDK."""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from datetime import timedelta
from typing import Any

from openaq import OpenAQ

from .cache import ResponseCache

LOCATION_TTL = timedelta(hours=24)
LATEST_TTL = timedelta(minutes=5)
MEASUREMENT_TTL = timedelta(hours=1)
CATALOG_TTL = timedelta(days=7)


def _to_dict(response: Any) -> dict[str, Any]:
    if hasattr(response, "model_dump"):
        return response.model_dump(mode="json", by_alias=True)
    if hasattr(response, "json"):
        raw = response.json()
        return json.loads(raw) if isinstance(raw, str) else raw
    if isinstance(response, dict):
        return response
    raise TypeError(f"Unsupported OpenAQ SDK response type: {type(response)!r}")


class OpenAQAdapter:
    """Small cached adapter around the official synchronous OpenAQ SDK."""

    def __init__(self, cache: ResponseCache, client: OpenAQ | None = None) -> None:
        self.cache = cache
        self._client = client
        self._request_lock = threading.Lock()

    @property
    def client(self) -> OpenAQ:
        """Create the official SDK client lazily after environment setup."""
        if self._client is None:
            # openaq 0.7 raises RateLimitError before sending another request.
            # It never sleeps, which keeps MCP tool latency bounded.
            self._client = OpenAQ()
        return self._client

    def close(self) -> None:
        """Close the SDK client if this adapter initialized it."""
        if self._client is not None:
            self._client.close()

    def _cached(
        self,
        key: str,
        ttl: timedelta,
        request: Callable[[], Any],
    ) -> tuple[dict[str, Any], bool]:
        """Serialize a cache miss and return the response plus hit state."""

        def load() -> dict[str, Any]:
            """Run one SDK request while holding the adapter request lock."""
            with self._request_lock:
                return _to_dict(request())

        return self.cache.get_or_set(key, ttl, load)

    def find_locations(
        self,
        *,
        iso: str | None,
        bbox: tuple[float, float, float, float] | None,
        coordinates: tuple[float, float] | None,
        radius: int | None,
        parameters_id: int | None,
        monitor: bool | None,
        limit: int,
    ) -> tuple[dict[str, Any], bool]:
        """Find a bounded first page of locations matching one geography."""

        arguments = {
            "iso": iso,
            "bbox": bbox,
            "coordinates": coordinates,
            "radius": radius,
            "parameters_id": parameters_id,
            "monitor": monitor,
            "limit": limit,
            "page": 1,
        }
        key = "locations:" + json.dumps(arguments, sort_keys=True, separators=(",", ":"))
        return self._cached(
            key,
            LOCATION_TTL,
            lambda: self.client.locations.list(**arguments),
        )

    def get_location(self, location_id: int) -> tuple[dict[str, Any], bool]:
        """Return one location and its sensors, cached for 24 hours."""
        return self._cached(
            f"location:{location_id}",
            LOCATION_TTL,
            lambda: self.client.locations.get(location_id),
        )

    def get_latest(self, location_id: int) -> tuple[dict[str, Any], bool]:
        """Return the latest values for a location, cached for five minutes."""
        return self._cached(
            f"latest:{location_id}",
            LATEST_TTL,
            lambda: self.client.locations.latest(location_id),
        )

    def get_sensor(self, sensor_id: int) -> tuple[dict[str, Any], bool]:
        """Return sensor metadata and coverage, cached for 24 hours."""
        return self._cached(
            f"sensor:{sensor_id}",
            LOCATION_TTL,
            lambda: self.client.sensors.get(sensor_id),
        )

    def list_parameters(self, parameter_type: str | None = None) -> tuple[dict[str, Any], bool]:
        """Return the parameter catalog, cached for seven days."""
        arguments = {
            "parameter_type": parameter_type,
            "limit": 1000,
            "page": 1,
            "order_by": "id",
            "sort_order": "asc",
        }
        key = "parameters:" + json.dumps(arguments, sort_keys=True, separators=(",", ":"))
        return self._cached(
            key,
            CATALOG_TTL,
            lambda: self.client.parameters.list(**arguments),
        )

    def list_countries(self, *, parameters_id: int, limit: int) -> tuple[dict[str, Any], bool]:
        """Return countries reporting a parameter, cached for seven days."""
        arguments = {
            "parameters_id": parameters_id,
            "limit": limit,
            "page": 1,
            "order_by": "id",
            "sort_order": "asc",
        }
        key = "countries:" + json.dumps(arguments, sort_keys=True, separators=(",", ":"))
        return self._cached(
            key,
            CATALOG_TTL,
            lambda: self.client.countries.list(**arguments),
        )

    def get_measurements(
        self,
        *,
        sensor_id: int,
        data: str,
        rollup: str | None,
        datetime_from: str,
        datetime_to: str,
        limit: int,
        page: int = 1,
    ) -> tuple[dict[str, Any], bool]:
        """Return one cached page from a raw or aggregate measurement resource."""
        arguments: dict[str, Any] = {
            "sensors_id": sensor_id,
            "data": data,
            "rollup": rollup,
            "page": page,
            "limit": limit,
        }
        arguments["datetime_from"] = datetime_from
        arguments["datetime_to"] = datetime_to
        key = "measurements:" + json.dumps(arguments, sort_keys=True, separators=(",", ":"))
        return self._cached(
            key,
            MEASUREMENT_TTL,
            lambda: self.client.measurements.list(**arguments),
        )
