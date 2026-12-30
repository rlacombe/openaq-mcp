"""Cached, rate-limited, serialized access to the official OpenAQ Python SDK."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
from openaq import OpenAQ
from openaq._sync.transport import Transport
from openaq.shared.responses import MeasurementsResponse
from openaq.shared.transport import check_response

from .cache import ResponseCache
from .policy import (
    API_CALLS_PER_HOUR,
    API_CALLS_PER_MINUTE,
    MAX_API_RETRIES,
    MAX_INTERACTIVE_RETRY_WAIT_SECONDS,
    PolicyError,
)

LOCATION_TTL = timedelta(hours=24)
LATEST_TTL = timedelta(minutes=5)
MEASUREMENT_TTL = timedelta(hours=1)
CATALOG_TTL = timedelta(days=7)

RETRY_BACKOFF_SECONDS = 0.5
RATE_LIMIT_FALLBACK_SECONDS = 60.0


class _BoundedOpenAQTransport(Transport):
    """Use the OpenAQ SDK with explicit connect and read timeouts on every call.

    The SDK's default transport builds an ``httpx.Request`` directly and passes
    it to ``Client.send``, bypassing the client's configured timeouts. Routing
    through ``Client.request`` retains explicit timeouts so stalled upstream
    connections cannot hang an MCP tool indefinitely.
    """

    def __init__(self, timeout: httpx.Timeout | None = None) -> None:
        self.client = httpx.Client(timeout=timeout or httpx.Timeout(30.0, connect=10.0))

    def send_request(
        self,
        method: str,
        url: str,
        params: httpx.QueryParams | Mapping[str, str | int | float | bool] | None,
        headers: httpx.Headers | Mapping[str, str],
    ) -> httpx.Response:
        return check_response(self.client.request(method, url, params=params, headers=headers))


def _to_dict(response: Any) -> dict[str, Any]:
    if hasattr(response, "model_dump"):
        return response.model_dump(mode="json", by_alias=True)
    if hasattr(response, "json"):
        raw = response.json()
        return json.loads(raw) if isinstance(raw, str) else raw
    if isinstance(response, dict):
        return response
    raise TypeError(f"Unsupported OpenAQ SDK response type: {type(response)!r}")


def _header_value(headers: Any, name: str) -> str | int | float | None:
    """Read a header value from dicts (kebab-case or camelCase) or SDK objects."""
    if headers is None:
        return None
    normalized = name.lower()
    camel = "".join(
        part if index == 0 else part.capitalize()
        for index, part in enumerate(normalized.split("-"))
    )
    if isinstance(headers, Mapping):
        for key, value in headers.items():
            key_str = str(key)
            if key_str.lower() == normalized or key_str == camel:
                return value
        return None
    return getattr(headers, normalized.replace("-", "_"), None)


def _date_bounds(datetime_from: str, datetime_to: str) -> tuple[str, str]:
    """Convert an ISO 8601 interval into inclusive YYYY-MM-DD bounds for `/days`."""
    start = datetime.fromisoformat(datetime_from.replace("Z", "+00:00"))
    end = datetime.fromisoformat(datetime_to.replace("Z", "+00:00"))
    start_date = start.date()
    is_midnight = (
        end.hour == 0 and end.minute == 0 and end.second == 0 and end.microsecond == 0
    )
    end_date = (end - timedelta(days=1)).date() if is_midnight and end > start else end.date()
    if end_date < start_date:
        end_date = start_date
    return start_date.isoformat(), end_date.isoformat()


class OpenAQAdapter:
    """Cached, rate-limited adapter around the official synchronous OpenAQ SDK."""

    def __init__(
        self,
        cache: ResponseCache,
        client: OpenAQ | None = None,
        *,
        calls_per_minute: int = API_CALLS_PER_MINUTE,
        calls_per_hour: int = API_CALLS_PER_HOUR,
        max_wait_seconds: float = MAX_INTERACTIVE_RETRY_WAIT_SECONDS,
        max_retries: int = MAX_API_RETRIES,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.cache = cache
        self._client = client
        self._request_lock = threading.Lock()
        self.calls_per_minute = calls_per_minute
        self.calls_per_hour = calls_per_hour
        self.max_wait_seconds = max_wait_seconds
        self.max_retries = max_retries
        self._clock = clock
        self._sleep = sleep
        self._calls_minute = 0
        self._calls_hour = 0
        now = self._clock()
        self._minute_window_start = now
        self._hour_window_start = now
        self._server_remaining: int | None = None
        self._server_reset_at: float | None = None

    @property
    def client(self) -> OpenAQ:
        """Create the official SDK client lazily with bounded request timeouts."""
        if self._client is None:
            self._client = OpenAQ(_transport=_BoundedOpenAQTransport())
        return self._client

    def close(self) -> None:
        """Close the SDK client if this adapter initialized it."""
        if self._client is not None:
            self._client.close()

    def _wait_or_reject(self, delay: float, message: str, rule: str) -> None:
        if delay <= 0:
            return
        if delay <= self.max_wait_seconds:
            self._sleep(delay)
            return
        raise PolicyError(
            "RATE_LIMIT_EXCEEDED",
            message,
            rule,
            retryable=True,
            retry_after_seconds=round(delay, 2),
        )

    def _throttle(self) -> None:
        """Enforce server-reported budgets and local per-minute/per-hour ceilings."""
        now = self._clock()

        if self._server_remaining == 0 and self._server_reset_at is not None:
            server_wait = self._server_reset_at - now
            self._wait_or_reject(
                server_wait,
                f"OpenAQ API rate limit is exhausted; retry after {server_wait:.1f}s.",
                "respect OpenAQ x-ratelimit-remaining and x-ratelimit-reset headers",
            )
            self._server_remaining = None
            self._server_reset_at = None
            now = self._clock()

        if now - self._minute_window_start >= 60:
            self._minute_window_start, self._calls_minute = now, 0
        if now - self._hour_window_start >= 3_600:
            self._hour_window_start, self._calls_hour = now, 0

        if self._calls_minute >= self.calls_per_minute:
            minute_wait = 60 - (now - self._minute_window_start)
            self._wait_or_reject(
                minute_wait,
                f"Local OpenAQ per-minute budget ({self.calls_per_minute}/min) reached.",
                f"uncached API calls <= {self.calls_per_minute} per minute",
            )
            self._minute_window_start, self._calls_minute = self._clock(), 0

        if self._calls_hour >= self.calls_per_hour:
            hour_wait = 3_600 - (now - self._hour_window_start)
            self._wait_or_reject(
                hour_wait,
                f"Local OpenAQ per-hour budget ({self.calls_per_hour}/hr) reached.",
                f"uncached API calls <= {self.calls_per_hour} per hour",
            )
            self._hour_window_start, self._calls_hour = self._clock(), 0

        self._calls_minute += 1
        self._calls_hour += 1
        if self._server_remaining is not None:
            self._server_remaining = max(self._server_remaining - 1, 0)

    def _capture_rate_limit_headers(self, source: Any) -> None:
        """Record server-provided budget headers across relative and Unix resets."""
        headers = (
            source.get("headers", source)
            if isinstance(source, Mapping)
            else getattr(source, "headers", source)
        )
        if headers is None:
            return
        remaining = _header_value(headers, "x-ratelimit-remaining")
        reset = _header_value(headers, "x-ratelimit-reset")
        if remaining is None and reset is None:
            return

        try:
            self._server_remaining = int(remaining) if remaining is not None else None
        except (TypeError, ValueError):
            self._server_remaining = None

        try:
            reset_value = float(reset) if reset is not None else None
        except (TypeError, ValueError):
            reset_value = None
        if reset_value is None:
            self._server_reset_at = None
        elif reset_value > 86_400:
            if reset_value > 10_000_000_000:
                reset_value /= 1_000
            self._server_reset_at = max(reset_value, self._clock())
        else:
            self._server_reset_at = self._clock() + max(reset_value, 0.0)

    @staticmethod
    def _exception_headers(exc: Exception) -> Any:
        response = getattr(exc, "response", None)
        return getattr(response, "headers", None) or getattr(exc, "headers", None)

    @staticmethod
    def _is_rate_limit_error(exc: Exception) -> bool:
        return (
            getattr(exc, "status_code", None) == 429
            or "ratelimit" in type(exc).__name__.lower()
        )

    @classmethod
    def _is_retryable(cls, exc: Exception) -> bool:
        status_code = getattr(exc, "status_code", None)
        return (
            cls._is_rate_limit_error(exc)
            or (isinstance(status_code, int) and 500 <= status_code < 600)
        )

    def _retry_delay(self, exc: Exception, attempt: int) -> float:
        headers = self._exception_headers(exc)
        retry_after = _header_value(headers, "retry-after")
        if retry_after is not None:
            try:
                return max(float(retry_after), 0.0)
            except (TypeError, ValueError):
                try:
                    return max(
                        parsedate_to_datetime(str(retry_after)).timestamp() - self._clock(),
                        0.0,
                    )
                except (TypeError, ValueError, IndexError, OverflowError):
                    pass

        if self._server_remaining == 0 and self._server_reset_at is not None:
            return max(self._server_reset_at - self._clock(), 0.0)
        if self._is_rate_limit_error(exc):
            return RATE_LIMIT_FALLBACK_SECONDS
        return RETRY_BACKOFF_SECONDS * (2**attempt)

    def _execute(self, request: Callable[[], Any]) -> dict[str, Any]:
        """Run one serialized SDK call with rate-limit pacing and bounded retries."""
        with self._request_lock:
            for attempt in range(self.max_retries + 1):
                self._throttle()
                try:
                    raw = request()
                except Exception as exc:
                    headers = self._exception_headers(exc)
                    if headers is not None:
                        self._capture_rate_limit_headers(headers)
                    if not self._is_retryable(exc) or attempt == self.max_retries:
                        if self._is_rate_limit_error(exc):
                            delay = self._retry_delay(exc, attempt)
                            raise PolicyError(
                                "RATE_LIMIT_EXCEEDED",
                                f"OpenAQ API rate limit reached; retry after {delay:.1f}s.",
                                "respect OpenAQ rate limits",
                                retryable=True,
                                retry_after_seconds=round(delay, 2),
                            ) from exc
                        raise
                    delay = self._retry_delay(exc, attempt)
                    self._wait_or_reject(
                        delay,
                        f"OpenAQ API rate limit reached; retry after {delay:.1f}s.",
                        "respect OpenAQ rate limits",
                    )
                    continue

                payload = _to_dict(raw)
                self._capture_rate_limit_headers(payload)
                return payload
        raise RuntimeError("OpenAQ retry loop exited unexpectedly")  # pragma: no cover

    def _cached(
        self,
        key: str,
        ttl: timedelta,
        request: Callable[[], Any],
    ) -> tuple[dict[str, Any], bool]:
        """Serialize a cache miss and return the response plus hit state."""
        return self.cache.get_or_set(key, ttl, lambda: self._execute(request))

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
        """Return one cached page from a raw or aggregate measurement resource.

        OpenAQ's `/sensors/{id}/days` endpoint accepts `date_from`/`date_to`
        rather than `datetime_from`/`datetime_to` (which the SDK sends and the
        API silently ignores). When querying daily aggregates through the real
        SDK client, send the documented `date_from`/`date_to` parameters via
        the SDK's authenticated transport and response parser.
        """
        if data == "days" and rollup is None and hasattr(self.client, "_get"):
            date_from, date_to = _date_bounds(datetime_from, datetime_to)
            params = {
                "date_from": date_from,
                "date_to": date_to,
                "page": page,
                "limit": limit,
            }
            key = "measurements-days:" + json.dumps(
                {"sensor_id": sensor_id, **params}, sort_keys=True, separators=(",", ":")
            )
            return self._cached(
                key,
                MEASUREMENT_TTL,
                lambda: MeasurementsResponse.read_response(
                    self.client._get(f"/sensors/{sensor_id}/days", params=params)
                ),
            )

        arguments: dict[str, Any] = {
            "sensors_id": sensor_id,
            "data": data,
            "rollup": rollup,
            "page": page,
            "limit": limit,
            "datetime_from": datetime_from,
            "datetime_to": datetime_to,
        }
        key = "measurements:" + json.dumps(arguments, sort_keys=True, separators=(",", ":"))
        return self._cached(
            key,
            MEASUREMENT_TTL,
            lambda: self.client.measurements.list(**arguments),
        )
