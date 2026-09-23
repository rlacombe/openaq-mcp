"""Bounded, credential-free access to the OpenAQ public S3 archive."""

from __future__ import annotations

import csv
import gzip
import io
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx

from .policy import MAX_ARCHIVE_BYTES, MAX_ARCHIVE_OBJECTS, PolicyError

BUCKET_URL = "https://openaq-data-archive.s3.amazonaws.com"
XML_NAMESPACE = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
ARCHIVE_DATE = re.compile(r"-(\d{8})\.csv\.gz$")


@dataclass(frozen=True)
class ArchiveObject:
    """One compressed daily object listed in the public archive."""

    key: str
    size: int


class ArchiveClient:
    """List and read public archive objects while enforcing byte and object caps."""

    def __init__(self, client: httpx.Client | None = None) -> None:
        """Create a client, optionally reusing an injected HTTP client for tests."""
        self.client = client or httpx.Client(timeout=30, follow_redirects=True)
        self._owns_client = client is None

    def close(self) -> None:
        """Close the internally owned HTTP client."""
        if self._owns_client:
            self.client.close()

    def _list_prefix(self, prefix: str) -> list[ArchiveObject]:
        objects: list[ArchiveObject] = []
        continuation: str | None = None
        while True:
            params = {"list-type": "2", "prefix": prefix}
            if continuation:
                params["continuation-token"] = continuation
            response = self.client.get(BUCKET_URL, params=params)
            response.raise_for_status()
            root = ET.fromstring(response.content)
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
    ) -> list[ArchiveObject]:
        """Return daily objects overlapping a UTC interval in local time.

        The archive partitions records by each location's local calendar date.
        The complete manifest is checked before any object is downloaded.
        """
        local_zone = ZoneInfo(timezone)
        local_start = start.astimezone(local_zone)
        local_end = end.astimezone(local_zone)
        first_date = local_start.date()
        last_date = (local_end - timedelta(microseconds=1)).date()
        year_month = (local_start.year, local_start.month)
        final_year_month = (local_end.year, local_end.month)
        objects: list[ArchiveObject] = []
        while year_month <= final_year_month:
            year, month = year_month
            prefix = f"records/csv.gz/locationid={location_id}/year={year:04d}/month={month:02d}/"
            for item in self._list_prefix(prefix):
                match = ARCHIVE_DATE.search(item.key)
                if match is None:
                    continue
                object_date = datetime.strptime(match.group(1), "%Y%m%d").date()
                if first_date <= object_date <= last_date:
                    objects.append(item)
            year_month = (year + 1, 1) if month == 12 else (year, month + 1)
        unique = sorted({item.key: item for item in objects}.values(), key=lambda item: item.key)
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
    ) -> tuple[int, int, int]:
        """Download each object once and emit rows for all requested sensors.

        Returns compressed bytes downloaded, objects downloaded, and rows
        emitted. The callback lets jobs write rows without retaining the full
        result table in memory.
        """
        bytes_downloaded = 0
        objects_downloaded = 0
        rows_emitted = 0
        for item in manifest:
            response = self.client.get(f"{BUCKET_URL}/{quote(item.key, safe='/=')}")
            response.raise_for_status()
            bytes_downloaded += len(response.content)
            objects_downloaded += 1
            with gzip.GzipFile(fileobj=io.BytesIO(response.content)) as compressed:
                text = io.TextIOWrapper(compressed, encoding="utf-8-sig", newline="")
                for row in csv.DictReader(text):
                    row_sensor = row.get("sensors_id") or row.get("sensor_id")
                    if row_sensor is None or int(row_sensor) not in sensor_ids:
                        continue
                    timestamp_text = row.get("datetime")
                    if not timestamp_text:
                        continue
                    timestamp = datetime.fromisoformat(timestamp_text.replace("Z", "+00:00"))
                    if not start <= timestamp.astimezone(UTC) < end:
                        continue
                    emit(
                        {
                            "locationId": int(row["location_id"]),
                            "sensorsId": int(row_sensor),
                            "location": row.get("location"),
                            "datetime": timestamp_text,
                            "coordinates": {
                                "latitude": float(row["lat"]),
                                "longitude": float(row["lon"]),
                            },
                            "parameter": row.get("parameter"),
                            "units": row.get("units") or row.get("unit"),
                            "value": float(row["value"]),
                        }
                    )
                    rows_emitted += 1
        return bytes_downloaded, objects_downloaded, rows_emitted

    def measurements(
        self,
        *,
        manifest: list[ArchiveObject],
        sensor_id: int,
        start: datetime,
        end: datetime,
        max_results: int,
    ) -> tuple[list[dict[str, Any]], int, int, bool]:
        """Return a bounded inline series for one sensor from a checked manifest.

        The tuple contains rows, compressed bytes, downloaded object count, and
        a truncation flag. Multi-sensor jobs use `measurements_for_sensors`.
        """
        rows: list[dict[str, Any]] = []
        bytes_downloaded = 0
        objects_downloaded = 0
        truncated = False
        for item in manifest:
            response = self.client.get(f"{BUCKET_URL}/{quote(item.key, safe='/=')}")
            response.raise_for_status()
            bytes_downloaded += len(response.content)
            objects_downloaded += 1
            with gzip.GzipFile(fileobj=io.BytesIO(response.content)) as compressed:
                text = io.TextIOWrapper(compressed, encoding="utf-8-sig", newline="")
                for row in csv.DictReader(text):
                    row_sensor = row.get("sensors_id") or row.get("sensor_id")
                    if row_sensor is None or int(row_sensor) != sensor_id:
                        continue
                    timestamp_text = row.get("datetime")
                    if not timestamp_text:
                        continue
                    timestamp = datetime.fromisoformat(timestamp_text.replace("Z", "+00:00"))
                    timestamp_utc = timestamp.astimezone(UTC)
                    if not start <= timestamp_utc < end:
                        continue
                    if len(rows) >= max_results:
                        truncated = True
                        return rows, bytes_downloaded, objects_downloaded, truncated
                    rows.append(
                        {
                            "locationId": int(row["location_id"]),
                            "sensorsId": int(row_sensor),
                            "location": row.get("location"),
                            "datetime": timestamp_text,
                            "coordinates": {
                                "latitude": float(row["lat"]),
                                "longitude": float(row["lon"]),
                            },
                            "parameter": row.get("parameter"),
                            "units": row.get("units") or row.get("unit"),
                            "value": float(row["value"]),
                        }
                    )
        return rows, bytes_downloaded, objects_downloaded, truncated
