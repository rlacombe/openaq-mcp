from __future__ import annotations

import gzip
from datetime import UTC, date, datetime

import httpx
import pytest

from openaq_mcp.archive import ArchiveClient, ArchiveObject
from openaq_mcp.cache import ResponseCache
from openaq_mcp.policy import PolicyError


def _listing(keys: list[tuple[str, int]]) -> bytes:
    items = "".join(
        f"<Contents><Key>{key}</Key><Size>{size}</Size></Contents>" for key, size in keys
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"<IsTruncated>false</IsTruncated>{items}</ListBucketResult>"
    ).encode()


def test_manifest_lists_at_year_granularity_and_caches_historical_results(tmp_path) -> None:
    prefixes: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        prefix = request.url.params["prefix"]
        prefixes.append(prefix)
        assert request.url.params["max-keys"] == "1000"
        return httpx.Response(
            200,
            content=_listing(
                [
                    (prefix + "month=01/location-2178-20240131.csv.gz", 100),
                    (prefix + "month=02/location-2178-20240201.csv.gz", 120),
                    (prefix + "month=02/location-2178-20240210.csv.gz", 140),
                ]
            ),
        )

    cache = ResponseCache(tmp_path / "archive.sqlite3")
    archive = ArchiveClient(httpx.Client(transport=httpx.MockTransport(handler)), cache=cache)
    manifest = archive.manifest(
        location_id=2178,
        timezone="America/Denver",
        start=datetime(2024, 1, 31, 23, tzinfo=UTC),
        end=datetime(2024, 2, 2, tzinfo=UTC),
        now=datetime(2026, 1, 1, tzinfo=UTC),
    )
    cached_manifest = archive.manifest(
        location_id=2178,
        timezone="America/Denver",
        start=datetime(2024, 1, 31, 23, tzinfo=UTC),
        end=datetime(2024, 2, 2, tzinfo=UTC),
        now=datetime(2026, 1, 1, tzinfo=UTC),
    )

    assert prefixes == ["records/csv.gz/locationid=2178/year=2024/"]
    assert len(manifest) == 2
    assert cached_manifest == manifest


def test_archive_download_is_shared_across_requested_sensors() -> None:
    csv_data = (
        "location_id,sensors_id,location,datetime,lat,lon,parameter,units,value\n"
        "1,10,Alpha,,1,2,pm25,ug/m3,1\n"
        "1,10,Alpha,2024-01-01T00:00:00Z,1,2,pm25,ug/m3,not-a-float\n"
        "1,10,Alpha,2023-12-31T00:00:00Z,1,2,pm25,ug/m3,2\n"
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
    assert not archive.last_matched_by_parameter


def test_archive_falls_back_to_parameter_name_when_legacy_sensor_ids_differ() -> None:
    csv_data = (
        "location_id,sensors_id,location,datetime,lat,lon,parameter,units,value\n"
        "2178,999,Alpha,2020-03-01T01:00:00+00:00,40.0,-105.0,pm25,ug/m3,10\n"
        "2178,999,Alpha,2020-03-01T02:00:00+00:00,40.0,-105.0,pm25,ug/m3,14\n"
        "2178,888,Alpha,2020-03-01T02:00:00+00:00,40.0,-105.0,no2,ug/m3,20\n"
    )
    compressed = gzip.compress(csv_data.encode())
    archive = ArchiveClient(
        httpx.Client(
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=compressed))
        )
    )

    rows, _, _, truncated = archive.measurements(
        manifest=[ArchiveObject("location-2178-20200301.csv.gz", len(compressed))],
        sensor_id=12345,
        parameter_name="pm25",
        start=datetime(2020, 3, 1, tzinfo=UTC),
        end=datetime(2020, 3, 2, tzinfo=UTC),
        max_results=10,
    )
    assert len(rows) == 2
    assert not truncated
    assert archive.last_matched_by_parameter

    daily, downloaded, objects = archive.daily_means(
        manifest=[
            ArchiveObject("location-2178-20200301.csv.gz", len(compressed)),
            ArchiveObject("location-2178-20200302.csv.gz", len(compressed)),
        ],
        sensor_ids={12345},
        parameter_name="pm25",
        start=datetime(2020, 3, 1, tzinfo=UTC),
        end=datetime(2020, 3, 3, tzinfo=UTC),
        exclude_dates={date(2020, 3, 2)},
    )
    assert objects == 1
    assert downloaded == len(compressed)
    assert len(daily) == 1
    assert daily[0]["value"] == 12.0
    assert daily[0]["observationCount"] == 2
    assert daily[0]["datetime"] == "2020-03-01T12:00:00Z"
    assert daily[0]["source"] == "openaq-s3-archive"
    assert archive.last_matched_by_parameter


def test_daily_means_skips_excluded_row_dates_without_filename_date() -> None:
    csv_data = (
        "location_id,sensors_id,location,datetime,lat,lon,parameter,units,value\n"
        "2178,10,Alpha,2020-03-01T01:00:00Z,40.0,-105.0,pm25,ug/m3,10\n"
    )
    compressed = gzip.compress(csv_data.encode())
    archive = ArchiveClient(
        httpx.Client(
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=compressed))
        )
    )
    daily, _, objects = archive.daily_means(
        manifest=[ArchiveObject("undated.csv.gz", len(compressed))],
        sensor_ids={10},
        parameter_name="pm25",
        start=datetime(2020, 3, 1, tzinfo=UTC),
        end=datetime(2020, 3, 2, tzinfo=UTC),
        exclude_dates={date(2020, 3, 1)},
    )
    assert objects == 1
    assert daily == []


def test_archive_retries_transient_failures_and_enforces_size_and_format_guards() -> None:
    sleeps: list[float] = []
    list_attempts = 0

    def flaky_list(request: httpx.Request) -> httpx.Response:
        nonlocal list_attempts
        list_attempts += 1
        if list_attempts == 1:
            raise httpx.ReadTimeout("timeout")
        if list_attempts == 2:
            return httpx.Response(503, text="busy")
        return httpx.Response(200, content=_listing([]))

    flaky = ArchiveClient(
        httpx.Client(transport=httpx.MockTransport(flaky_list)),
        max_retries=2,
        retry_backoff=0.25,
        sleep=sleeps.append,
    )
    assert flaky._list_prefix("prefix/") == []
    assert sleeps == [0.25, 0.5]

    always_timeout = ArchiveClient(
        httpx.Client(
            transport=httpx.MockTransport(lambda _: (_ for _ in ()).throw(httpx.ReadTimeout("x")))
        ),
        max_retries=1,
        sleep=lambda _: None,
    )
    with pytest.raises(httpx.ReadTimeout):
        always_timeout._list_prefix("prefix/")

    bad_status = ArchiveClient(
        httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(403, text="denied"))),
        max_retries=2,
        sleep=lambda _: None,
    )
    with pytest.raises(httpx.HTTPStatusError):
        bad_status._list_prefix("prefix/")

    bad_xml = ArchiveClient(
        httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, content=b"<bad"))),
        max_retries=0,
    )
    with pytest.raises(RuntimeError, match="invalid XML"):
        bad_xml._list_prefix("prefix/")

    dl_attempts = 0
    valid_gz = gzip.compress(b"location_id,sensors_id,datetime,parameter,units,value\n")

    def flaky_download(request: httpx.Request) -> httpx.Response:
        nonlocal dl_attempts
        dl_attempts += 1
        if dl_attempts == 1:
            raise httpx.ReadTimeout("slow")
        if dl_attempts == 2:
            return httpx.Response(502, text="bad gateway")
        return httpx.Response(200, content=valid_gz)

    dl_sleeps: list[float] = []
    retry_dl = ArchiveClient(
        httpx.Client(transport=httpx.MockTransport(flaky_download)),
        max_retries=2,
        retry_backoff=0.1,
        sleep=dl_sleeps.append,
    )
    assert retry_dl._download_object("a.csv.gz") == valid_gz
    assert dl_sleeps == [0.1, 0.2]

    with pytest.raises(httpx.ReadTimeout):
        always_timeout._download_object("a.csv.gz")

    not_found = ArchiveClient(
        httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(404))),
        max_retries=2,
        sleep=lambda _: None,
    )
    with pytest.raises(httpx.HTTPStatusError):
        not_found._download_object("missing.csv.gz")

    too_big = ArchiveClient(
        httpx.Client(
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=b"x" * 12))
        ),
        max_object_bytes=10,
    )
    with pytest.raises(PolicyError) as obj_err:
        too_big._download_object("big.csv.gz")
    assert obj_err.value.code == "ARCHIVE_OBJECT_TOO_LARGE"

    bomb = gzip.compress(b"a" * 200)
    bomb_client = ArchiveClient(
        httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, content=bomb))),
        max_decompressed_bytes=50,
    )
    with pytest.raises(PolicyError) as dec_err:
        bomb_client._read_rows("bomb.csv.gz")
    assert dec_err.value.code == "ARCHIVE_DECOMPRESSED_LIMIT_EXCEEDED"

    bad_gz = ArchiveClient(
        httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, content=b"notgz")))
    )
    with pytest.raises(RuntimeError, match="invalid gzip"):
        bad_gz._read_rows("bad.csv.gz")

    bad_csv = ArchiveClient(
        httpx.Client(
            transport=httpx.MockTransport(
                lambda _: httpx.Response(200, content=gzip.compress(b"\xff\xfe"))
            )
        )
    )
    with pytest.raises(RuntimeError, match="invalid CSV"):
        bad_csv._read_rows("badcsv.csv.gz")


def test_daily_means_caches_completed_chunks_and_repairs_failed_chunk(tmp_path) -> None:
    def make_day(day: str, value: float) -> bytes:
        text = (
            "location_id,sensors_id,location,datetime,lat,lon,parameter,units,value\n"
            f"2178,10,Alpha,{day}T06:00:00Z,40.0,-105.0,pm25,ug/m3,{value}\n"
        )
        return gzip.compress(text.encode())

    bodies = {
        "location-2178-20200101.csv.gz": make_day("2020-01-01", 10.0),
        "location-2178-20200102.csv.gz": make_day("2020-01-02", 20.0),
        "location-2178-20200103.csv.gz": make_day("2020-01-03", 30.0),
    }
    manifest = [ArchiveObject(key, len(body)) for key, body in bodies.items()]
    downloads: list[str] = []
    fail_third = [True]

    def handler(request: httpx.Request) -> httpx.Response:
        key = request.url.path.lstrip("/")
        downloads.append(key)
        if key.endswith("20200103.csv.gz") and fail_third[0]:
            return httpx.Response(503, text="temporary error")
        return httpx.Response(200, content=bodies[key])

    cache = ResponseCache(tmp_path / "daily-chunks.sqlite3")
    archive = ArchiveClient(
        httpx.Client(transport=httpx.MockTransport(handler)),
        cache=cache,
        max_retries=0,
    )

    with pytest.raises(httpx.HTTPStatusError):
        archive.daily_means(
            manifest=manifest,
            sensor_ids={10},
            parameter_name="pm25",
            start=datetime(2020, 1, 1, tzinfo=UTC),
            end=datetime(2020, 1, 4, tzinfo=UTC),
            chunk_size=2,
            now=datetime(2026, 1, 1, tzinfo=UTC),
        )
    assert downloads == [
        "location-2178-20200101.csv.gz",
        "location-2178-20200102.csv.gz",
        "location-2178-20200103.csv.gz",
    ]

    # Second call reuses cached chunk 1 (0 downloads) and repairs only chunk 2 (1 download)
    downloads.clear()
    fail_third[0] = False
    rows, downloaded_bytes, downloaded_objects = archive.daily_means(
        manifest=manifest,
        sensor_ids={10},
        parameter_name="pm25",
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 1, 4, tzinfo=UTC),
        chunk_size=2,
        now=datetime(2026, 1, 1, tzinfo=UTC),
    )
    assert downloads == ["location-2178-20200103.csv.gz"]
    assert downloaded_objects == 1
    assert downloaded_bytes == len(bodies["location-2178-20200103.csv.gz"])
    assert [row["value"] for row in rows] == [10.0, 20.0, 30.0]
