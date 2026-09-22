from __future__ import annotations

from typing import Any

import pytest

from openaq_mcp.policy import PolicyError
from openaq_mcp.service import OpenAQService


class FakeAPI:
    calls: list[tuple[str, dict[str, Any]]]

    def __init__(self) -> None:
        self.calls = []

    def close(self) -> None:
        pass

    def get_location(self, location_id: int):
        self.calls.append(("location", {"location_id": location_id}))
        return (
            {
                "results": [
                    {
                        "id": location_id,
                        "timezone": "UTC",
                        "provider": {"id": 1, "name": "Provider"},
                        "licenses": [{"id": 1, "name": "License"}],
                        "sensors": [{"id": 10, "name": "pm25"}],
                    }
                ]
            },
            False,
        )

    def get_measurements(self, **arguments: Any):
        self.calls.append(("measurements", arguments))
        return {"meta": {"found": 1}, "results": [{"value": 12.0}]}, False


class FakeArchive:
    def close(self) -> None:
        pass


def test_daily_measurements_use_days_resource() -> None:
    api = FakeAPI()
    service = OpenAQService(api, FakeArchive())  # type: ignore[arg-type]
    result = service.get_measurements(
        location_id=1,
        sensor_id=10,
        datetime_from="2025-01-01T00:00:00Z",
        datetime_to="2025-01-10T00:00:00Z",
        resolution="day",
        max_results=10,
    )
    measurement_call = [call for call in api.calls if call[0] == "measurements"][0]
    assert measurement_call[1]["data"] == "days"
    assert result["provenance"]["source"] == "openaq-api"


def test_sensor_must_belong_to_location() -> None:
    service = OpenAQService(FakeAPI(), FakeArchive())  # type: ignore[arg-type]
    with pytest.raises(PolicyError) as caught:
        service.get_measurements(
            location_id=1,
            sensor_id=999,
            datetime_from="2025-01-01T00:00:00Z",
            datetime_to="2025-01-02T00:00:00Z",
            resolution="raw",
            max_results=10,
        )
    assert caught.value.code == "SENSOR_LOCATION_MISMATCH"

