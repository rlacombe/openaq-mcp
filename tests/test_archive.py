import gzip
from datetime import UTC, datetime

import httpx

from openaq_mcp.archive import ArchiveClient, ArchiveObject


def _listing(key: str, size: int) -> bytes:
    return f"""<?xml version="1.0" encoding="UTF-8"?>
    <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
      <IsTruncated>false</IsTruncated>
      <Contents><Key>{key}</Key><Size>{size}</Size></Contents>
    </ListBucketResult>""".encode()


def test_manifest_lists_each_overlapping_local_month() -> None:
    prefixes: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        prefix = request.url.params["prefix"]
        prefixes.append(prefix)
        month = prefix.split("month=")[1][:2]
        day = "31" if month == "01" else "01"
        filename = f"location-2178-2024{month}{day}.csv.gz"
        return httpx.Response(200, content=_listing(prefix + filename, 100))

    archive = ArchiveClient(httpx.Client(transport=httpx.MockTransport(handler)))
    manifest = archive.manifest(
        location_id=2178,
        timezone="America/Denver",
        start=datetime(2024, 1, 31, 23, tzinfo=UTC),
        end=datetime(2024, 2, 2, tzinfo=UTC),
    )

    assert len(prefixes) == 2
    assert len(manifest) == 2
    assert "month=01" in prefixes[0]
    assert "month=02" in prefixes[1]


def test_archive_download_is_shared_across_requested_sensors() -> None:
    csv_data = (
        "location_id,sensors_id,location,datetime,lat,lon,parameter,units,value\n"
        "1,10,Alpha,,1,2,pm25,ug/m3,1\n"
        "1,10,Alpha,2023-12-01T00:00:00Z,1,2,pm25,ug/m3,2\n"
        "1,10,Alpha,2024-01-01T00:00:00Z,1,2,pm25,ug/m3,3\n"
        "1,11,Alpha,2024-01-01T01:00:00Z,1,2,pm10,ug/m3,4\n"
        "1,12,Alpha,2024-01-01T02:00:00Z,1,2,no2,ug/m3,5\n"
    )
    compressed = gzip.compress(csv_data.encode())
    downloads = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal downloads
        downloads += 1
        return httpx.Response(200, content=compressed)

    archive = ArchiveClient(httpx.Client(transport=httpx.MockTransport(handler)))
    emitted: list[dict[str, object]] = []
    downloaded, objects, rows = archive.measurements_for_sensors(
        manifest=[ArchiveObject("object.csv.gz", len(compressed))],
        sensor_ids={10, 11},
        start=datetime(2024, 1, 1, tzinfo=UTC),
        end=datetime(2024, 1, 2, tzinfo=UTC),
        emit=emitted.append,
    )

    assert downloads == objects == 1
    assert downloaded == len(compressed)
    assert rows == 2
    assert [row["sensorsId"] for row in emitted] == [10, 11]
