import os
from datetime import UTC, datetime

import pytest

from openaq_mcp.archive import ArchiveClient

pytestmark = pytest.mark.skipif(
    os.getenv("LIVE_OPENAQ_TESTS") != "1",
    reason="set LIVE_OPENAQ_TESTS=1 to query the public archive",
)


def test_known_public_archive_object() -> None:
    client = ArchiveClient()
    try:
        start = datetime(2022, 5, 3, tzinfo=UTC)
        end = datetime(2022, 5, 4, tzinfo=UTC)
        manifest = client.manifest(
            location_id=2178,
            timezone="America/Denver",
            start=start,
            end=end,
        )
        rows, downloaded, objects_downloaded, truncated = client.measurements(
            manifest=manifest,
            sensor_id=3919,
            start=start,
            end=end,
            max_results=5,
        )
    finally:
        client.close()

    assert rows
    assert downloaded > 0
    assert objects_downloaded == 1
    assert truncated
    assert all(row["sensorsId"] == 3919 for row in rows)
