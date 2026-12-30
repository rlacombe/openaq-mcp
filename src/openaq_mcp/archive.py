"""Bounded, credential-free access to the OpenAQ public S3 archive."""

from __future__ import annotations

import csv
import gzip
import io
import re
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx

from .cache import ResponseCache
from .policy import (
    ARCHIVE_FRESHNESS,
    ARCHIVE_MAX_DECOMPRESSED_BYTES,
    ARCHIVE_MAX_OBJECT_BYTES,
    MAX_ARCHIVE_BYTES,
    MAX_ARCHIVE_OBJECTS,
    PolicyError,
)

BUCKET_URL = "https://openaq-data-archive.s3.amazonaws.com"
XML_NAMESPACE = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
ARCHIVE_DATE = re.compile(r"-(\d{8})\.csv\.gz$")
RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})
MANIFEST_CACHE_TTL = timedelta(days=7)
CHUNK_SIZE = 64 * 1024


@dataclass(frozen=True)
class ArchiveObject:
    """One compressed daily object listed in the public archive."""

    key: str
    size: int


def _parse_archive_row(row: dict[str, str | None]) -> dict[str, Any] | None:
    """Normalize one archive CSV row, skipping malformed values safely."""
    timestamp_text = row.get("datetime")
    raw_value = row.get("value")
    raw_location = row.get("location_id")
    raw_sensor = row.get("sensors_id") or row.get("sensor_id")
    if not timestamp_text or raw_value is None or raw_location is None or raw_sensor is None:
        return None
    try:
        timestamp = datetime.fromisoformat(timestamp_text.replace("Z", "+00:00"))
        value = float(raw_value)
        location_id = int(raw_location)
        sensor_id = int(raw_sensor)
        latitude = float(row["lat"]) if row.get("lat") not in {None, ""} else None
        longitude = float(row["lon"]) if row.get("lon") not in {None, ""} else None
    except (TypeError, ValueError):
        return None
    return {
        "locationId": location_id,
        "sensorsId": sensor_id,
        "location": row.get("location"),
        "datetime": timestamp_text,
        "_timestamp_utc": timestamp.astimezone(UTC),
        "_local_date": timestamp.date(),
        "coordinates": {"latitude": latitude, "longitude": longitude},
        "parameter": row.get("parameter"),
        "units": row.get("units") or row.get("unit"),
        "value": value,
    }


def _public_row(parsed: dict[str, Any]) -> dict[str, Any]:
    return {
        key: value for key, value in parsed.items() if not key.startswith("_")
    }


class ArchiveClient:
    """List and read public archive objects while enforcing byte, gzip, and retry caps."""

    def __init__(
        self,
        client: httpx.Client | None = None,
        *,
        cache: ResponseCache | None = None,
        max_retries: int = 3,
        retry_backoff: float = 0.5,
        max_object_bytes: int = ARCHIVE_MAX_OBJECT_BYTES,
        max_decompressed_bytes: int = ARCHIVE_MAX_DECOMPRESSED_BYTES,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        """Create a client, optionally reusing an injected HTTP client or cache."""
        self.client = client or httpx.Client(
            timeout=httpx.Timeout(20.0, connect=5.0),
            follow_redirects=True,
        )
        self._owns_client = client is None
        self.cache = cache
        self.max_retries = max_retries
        self.retry_backoff = retry_backoff
        self.max_object_bytes = max_object_bytes
        self.max_decompressed_bytes = max_decompressed_bytes
        self._sleep = sleep
        self.last_matched_by_parameter = False

    def close(self) -> None:
        """Close the internally owned HTTP client."""
        if self._owns_client:
            self.client.close()

    def _get_with_retries(
        self, url: str, *, params: dict[str, str] | None = None
    ) -> httpx.Response:
        for attempt in range(self.max_retries + 1):
            try:
                response = self.client.get(url, params=params)
            except httpx.HTTPError:
                if attempt == self.max_retries:
                    raise
                self._sleep(self.retry_backoff * (2**attempt))
                continue

            if response.status_code == 200:
                return response
            if response.status_code not in RETRYABLE_STATUS_CODES or attempt == self.max_retries:
                response.raise_for_status()
            self._sleep(self.retry_backoff * (2**attempt))
        raise RuntimeError("OpenAQ archive retry loop exited unexpectedly")  # pragma: no cover

    def _download_object(self, key: str) -> bytes:
        """Download one gzip object with bounded retries and compressed size cap."""
        url = f"{BUCKET_URL}/{quote(key, safe='/=')}"
        for attempt in range(self.max_retries + 1):
            try:
                with self.client.stream("GET", url) as response:
                    if response.status_code == 200:
                        content = bytearray()
                        for chunk in response.iter_bytes(CHUNK_SIZE):
                            content.extend(chunk)
                            if len(content) > self.max_object_bytes:
                                raise PolicyError(
                                    "ARCHIVE_OBJECT_TOO_LARGE",
                                    f"Archive object {key} exceeds the "
                                    f"{self.max_object_bytes}-byte per-object limit.",
                                    f"archive object compressed bytes <= {self.max_object_bytes}",
                                )
                        return bytes(content)
                    if (
                        response.status_code not in RETRYABLE_STATUS_CODES
                        or attempt == self.max_retries
                    ):
                        response.raise_for_status()
            except httpx.HTTPError:
                if attempt == self.max_retries:
                    raise
            self._sleep(self.retry_backoff * (2**attempt))
        raise RuntimeError("OpenAQ archive download loop exited unexpectedly")  # pragma: no cover

    def _decompress_limited(self, payload: bytes, key: str) -> bytes:
        """Decompress gzip payload while enforcing a maximum decompressed byte cap."""
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(payload)) as compressed:
                output = bytearray()
                while True:
                    chunk = compressed.read(CHUNK_SIZE)
                    if not chunk:
                        return bytes(output)
                    output.extend(chunk)
                    if len(output) > self.max_decompressed_bytes:
                        raise PolicyError(
                            "ARCHIVE_DECOMPRESSED_LIMIT_EXCEEDED",
                            f"Archive object {key} exceeds the "
                            f"{self.max_decompressed_bytes}-byte decompressed limit.",
                            f"archive decompressed bytes <= {self.max_decompressed_bytes}",
                        )
        except (OSError, EOFError) as exc:
            raise RuntimeError(
                f"OpenAQ archive returned an invalid gzip payload for {key}"
            ) from exc

    def _read_rows(self, key: str) -> tuple[list[dict[str, Any]], int]:
        """Download, safely decompress, and parse all valid rows from one object."""
        payload = self._download_object(key)
        decompressed = self._decompress_limited(payload, key)
        rows: list[dict[str, Any]] = []
        try:
            text = io.TextIOWrapper(io.BytesIO(decompressed), encoding="utf-8-sig", newline="")
            for raw_row in csv.DictReader(text):
                parsed = _parse_archive_row(raw_row)
                if parsed is not None:
                    rows.append(parsed)
        except (csv.Error, UnicodeDecodeError) as exc:
            raise RuntimeError(f"OpenAQ archive returned an invalid CSV payload for {key}") from exc
        return rows, len(payload)

    def _select_object_rows(
        self,
        rows: list[dict[str, Any]],
        *,
        sensor_ids: set[int],
        parameter_name: str | None,
        start: datetime,
        end: datetime,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Select interval rows by sensor ID, falling back to parameter name when needed.

        Historical OpenAQ S3 archive files can retain legacy sensor IDs that
        differ from the current v3 catalog. When no rows match the current
        sensor IDs but the location-day object contains the requested pollutant
        name, fall back to parameter-name matching and signal callers so they
        can record provenance warnings.
        """
        in_window = [row for row in rows if start <= row["_timestamp_utc"] < end]
        by_sensor = [row for row in in_window if row["sensorsId"] in sensor_ids]
        if by_sensor or not parameter_name:
            return by_sensor, False
        target = parameter_name.casefold()
        by_parameter = [
            row
            for row in in_window
            if (row.get("parameter") or "").casefold() == target
        ]
        return by_parameter, bool(by_parameter)

    def _list_prefix(self, prefix: str) -> list[ArchiveObject]:
        objects: list[ArchiveObject] = []
        continuation: str | None = None
        while True:
            params = {"list-type": "2", "prefix": prefix, "max-keys": "1000"}
            if continuation:
                params["continuation-token"] = continuation
            response = self._get_with_retries(BUCKET_URL, params=params)
            try:
                root = ET.fromstring(response.content)
            except ET.ParseError as exc:
                raise RuntimeError("OpenAQ archive listing returned invalid XML") from exc
            for item in root.findall("s3:Contents", XML_NAMESPACE):
                key = item.findtext("s3:Key", namespaces=XML_NAMESPACE)
                size = item.findtext("s3:Size", namespaces=XML_NAMESPACE)
                if key and size:
                    objects.append(ArchiveObject(key, int(size)))
            truncated = root.findtext("s3:IsTruncated", default="false", namespaces=XML_NAMESPACE)
            if truncated.lower() != "true":
                break
            continuation = root.findtext("s3:NextContinuationToken", namespaces=XML_NAMESPACE)
            if not continuation:
                raise RuntimeError("S3 listing was truncated without a continuation token")
        return objects

    def manifest(
        self,
        *,
        location_id: int,
        timezone: str,
        start: datetime,
        end: datetime,
        max_objects: int = MAX_ARCHIVE_OBJECTS,
        max_bytes: int = MAX_ARCHIVE_BYTES,
        now: datetime | None = None,
    ) -> list[ArchiveObject]:
        """Return daily objects overlapping a UTC interval in local time.

        Lists at year granularity (at most 366 daily objects per year, fitting
        in one S3 ListObjectsV2 page) to minimize S3 listing requests. Caches
        immutable historical manifests when a cache is attached.
        """
        local_zone = ZoneInfo(timezone)
        local_start = start.astimezone(local_zone)
        local_end = end.astimezone(local_zone)
        first_date = local_start.date()
        last_date = (local_end - timedelta(microseconds=1)).date()

        current = (now or datetime.now(UTC)).astimezone(UTC)
        cacheable = self.cache is not None and end <= current - ARCHIVE_FRESHNESS
        cache_key = (
            f"archive-manifest:{location_id}:{timezone}:"
            f"{first_date.isoformat()}:{last_date.isoformat()}"
        )
        cached = self.cache.get(cache_key) if cacheable and self.cache is not None else None
        if cached is not None:
            unique = [ArchiveObject(item["key"], int(item["size"])) for item in cached["objects"]]
        else:
            objects: list[ArchiveObject] = []
            for year in range(first_date.year, last_date.year + 1):
                prefix = f"records/csv.gz/locationid={location_id}/year={year:04d}/"
                for item in self._list_prefix(prefix):
                    match = ARCHIVE_DATE.search(item.key)
                    if match is None:
                        continue
                    object_date = datetime.strptime(match.group(1), "%Y%m%d").date()
                    if first_date <= object_date <= last_date:
                        objects.append(item)
            unique = sorted(
                {item.key: item for item in objects}.values(), key=lambda item: item.key
            )
            if cacheable and self.cache is not None:
                self.cache.put(
                    cache_key,
                    {"objects": [{"key": item.key, "size": item.size} for item in unique]},
                    MANIFEST_CACHE_TTL,
                )

        total_bytes = sum(item.size for item in unique)
        if len(unique) > max_objects:
            raise PolicyError(
                "ARCHIVE_OBJECT_LIMIT_EXCEEDED",
                f"The archive manifest contains {len(unique)} objects; the limit is {max_objects}.",
                f"archive objects <= {max_objects}",
            )
        if total_bytes > max_bytes:
            raise PolicyError(
                "ARCHIVE_BYTE_LIMIT_EXCEEDED",
                f"The archive manifest is {total_bytes} bytes; the limit is {max_bytes}.",
                f"archive bytes <= {max_bytes}",
            )
        return unique

    def measurements_for_sensors(
        self,
        *,
        manifest: list[ArchiveObject],
        sensor_ids: set[int],
        start: datetime,
        end: datetime,
        emit: Any,
        parameter_name: str | None = None,
    ) -> tuple[int, int, int]:
        """Download each object once and emit rows for all requested sensors."""
        bytes_downloaded = 0
        objects_downloaded = 0
        rows_emitted = 0
        matched_by_parameter = False
        for item in manifest:
            rows, size = self._read_rows(item.key)
            bytes_downloaded += size
            objects_downloaded += 1
            selected, used_fallback = self._select_object_rows(
                rows,
                sensor_ids=sensor_ids,
                parameter_name=parameter_name,
                start=start,
                end=end,
            )
            matched_by_parameter = matched_by_parameter or used_fallback
            for row in selected:
                emit(_public_row(row))
                rows_emitted += 1
        self.last_matched_by_parameter = matched_by_parameter
        return bytes_downloaded, objects_downloaded, rows_emitted

    def measurements(
        self,
        *,
        manifest: list[ArchiveObject],
        sensor_id: int,
        start: datetime,
        end: datetime,
        max_results: int,
        parameter_name: str | None = None,
    ) -> tuple[list[dict[str, Any]], int, int, bool]:
        """Return a bounded inline series for one sensor from a checked manifest."""
        rows: list[dict[str, Any]] = []
        bytes_downloaded = 0
        objects_downloaded = 0
        truncated = False
        matched_by_parameter = False
        for item in manifest:
            parsed_rows, size = self._read_rows(item.key)
            bytes_downloaded += size
            objects_downloaded += 1
            selected, used_fallback = self._select_object_rows(
                parsed_rows,
                sensor_ids={sensor_id},
                parameter_name=parameter_name,
                start=start,
                end=end,
            )
            matched_by_parameter = matched_by_parameter or used_fallback
            for row in selected:
                if len(rows) >= max_results:
                    truncated = True
                    self.last_matched_by_parameter = matched_by_parameter
                    return rows, bytes_downloaded, objects_downloaded, truncated
                rows.append(_public_row(row))
        self.last_matched_by_parameter = matched_by_parameter
        return rows, bytes_downloaded, objects_downloaded, truncated

    def daily_means(
        self,
        *,
        manifest: list[ArchiveObject],
        sensor_ids: set[int],
        parameter_name: str,
        start: datetime,
        end: datetime,
        exclude_dates: set[date] | None = None,
    ) -> tuple[list[dict[str, Any]], int, int]:
        """Compute daily arithmetic means from archive location-day objects.

        Generalized from AERIS's historical daily recovery path: skips objects
        for dates already covered by the API, matches current sensor IDs with a
        pollutant-name fallback for historical sensor ID changes, and labels
        each day at noon UTC to preserve the provider calendar date.
        """
        skip = exclude_dates or set()
        values_by_day: dict[date, list[float]] = {}
        meta_by_day: dict[date, dict[str, Any]] = {}
        bytes_downloaded = 0
        objects_downloaded = 0
        matched_by_parameter = False

        for item in manifest:
            match = ARCHIVE_DATE.search(item.key)
            if match is not None:
                object_date = datetime.strptime(match.group(1), "%Y%m%d").date()
                if object_date in skip:
                    continue
            parsed_rows, size = self._read_rows(item.key)
            bytes_downloaded += size
            objects_downloaded += 1
            selected, used_fallback = self._select_object_rows(
                parsed_rows,
                sensor_ids=sensor_ids,
                parameter_name=parameter_name,
                start=start,
                end=end,
            )
            matched_by_parameter = matched_by_parameter or used_fallback
            for row in selected:
                local_day = row["_local_date"]
                if local_day in skip:
                    continue
                values_by_day.setdefault(local_day, []).append(row["value"])
                meta_by_day.setdefault(local_day, row)

        self.last_matched_by_parameter = matched_by_parameter
        daily_rows: list[dict[str, Any]] = []
        for measurement_day in sorted(values_by_day):
            values = values_by_day[measurement_day]
            sample = meta_by_day[measurement_day]
            day_utc = (
                datetime.combine(measurement_day, datetime.min.time(), tzinfo=UTC)
                .replace(hour=12)
                .isoformat()
                .replace("+00:00", "Z")
            )
            daily_rows.append(
                {
                    "locationId": sample["locationId"],
                    "sensorsId": sample["sensorsId"],
                    "datetime": day_utc,
                    "period": {"datetimeFrom": {"utc": day_utc}},
                    "parameter": sample.get("parameter") or parameter_name,
                    "units": sample.get("units"),
                    "coordinates": sample.get("coordinates") or {},
                    "value": sum(values) / len(values),
                    "observationCount": len(values),
                    "source": "openaq-s3-archive",
                }
            )
        return daily_rows, bytes_downloaded, objects_downloaded
