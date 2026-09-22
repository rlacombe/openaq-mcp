from datetime import UTC, datetime

import httpx

from openaq_mcp.archive import ArchiveClient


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
