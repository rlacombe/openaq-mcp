from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from openaq_mcp.jobs import QueryJobs, ResultStore
from openaq_mcp.policy import PolicyError


class FakeAPI:
    def __init__(self, *, sensor_count: int = 1) -> None:
        self.sensor_count = sensor_count
        self.measurement_calls: list[dict[str, Any]] = []

    def get_location(self, location_id: int):
        return (
            {
                "results": [
                    {
                        "id": location_id,
                        "name": f"Location {location_id}",
                        "timezone": "UTC",
                        "provider": {"name": "Provider"},
                        "licenses": [{"name": "License"}],
                        "sensors": [
                            {"id": location_id * 100 + index, "parameter": {"id": 2}}
                            for index in range(self.sensor_count)
                        ],
                    }
                ]
            },
            False,
        )

    def get_measurements(self, **arguments: Any):
        self.measurement_calls.append(arguments)
        return (
            {
                "meta": {"found": 1},
                "results": [
                    {
                        "datetime": {"utc": "2024-01-01T00:00:00Z"},
                        "value": 12.5,
                        "parameter": {"name": "pm25"},
                        "units": "µg/m³",
                    }
                ],
            },
            False,
        )


class FakeArchive:
    pass


def test_plan_run_and_inspect_file_backed_api_query(tmp_path: Path) -> None:
    api = FakeAPI()
    jobs = QueryJobs(api, FakeArchive(), ResultStore(tmp_path))  # type: ignore[arg-type]

    planned = jobs.plan_query(
        location_ids=[1, 2],
        parameter_id=2,
        datetime_from="2024-01-01T00:00:00Z",
        datetime_to="2024-01-02T00:00:00Z",
        resolution="hour",
    )
    plan = planned["data"]
    assert plan["estimate"]["sensors"] == 2
    assert plan["estimate"]["api_requests"] == 4

    completed = jobs.run_query(plan_id=plan["plan_id"])
    output = Path(completed["data"]["output"]["path"])
    assert output.is_file()
    assert completed["data"]["output"]["rows"] == 2
    assert completed["usage"]["api_requests"] == 4
    assert len(api.measurement_calls) == 2

    inspected = jobs.inspect_result(result_id=plan["plan_id"])
    assert inspected["data"]["status"] == "complete"
    assert inspected["data"]["output"]["rows"] == 2


def test_plan_deduplicates_locations(tmp_path: Path) -> None:
    jobs = QueryJobs(FakeAPI(), FakeArchive(), ResultStore(tmp_path))  # type: ignore[arg-type]
    response = jobs.plan_query(
        location_ids=[1, 1],
        parameter_id=2,
        datetime_from="2024-01-01T00:00:00Z",
        datetime_to="2024-01-02T00:00:00Z",
        resolution="day",
    )
    assert response["data"]["query"]["location_ids"] == [1]


def test_plan_rejects_more_than_500_sensors(tmp_path: Path) -> None:
    jobs = QueryJobs(FakeAPI(sensor_count=501), FakeArchive(), ResultStore(tmp_path))  # type: ignore[arg-type]
    with pytest.raises(PolicyError) as caught:
        jobs.plan_query(
            location_ids=[1],
            parameter_id=2,
            datetime_from="2024-01-01T00:00:00Z",
            datetime_to="2024-01-02T00:00:00Z",
            resolution="day",
        )
    assert caught.value.code == "BULK_SENSOR_LIMIT_EXCEEDED"


def test_plan_rejects_api_work_above_shared_job_budget(tmp_path: Path) -> None:
    jobs = QueryJobs(FakeAPI(), FakeArchive(), ResultStore(tmp_path))  # type: ignore[arg-type]
    with pytest.raises(PolicyError) as caught:
        jobs.plan_query(
            location_ids=list(range(1, 27)),
            parameter_id=2,
            datetime_from="2024-01-01T00:00:00Z",
            datetime_to="2024-01-02T00:00:00Z",
            resolution="day",
        )
    assert caught.value.code == "BULK_API_BUDGET_EXCEEDED"


def test_result_store_rejects_path_traversal(tmp_path: Path) -> None:
    store = ResultStore(tmp_path)
    with pytest.raises(PolicyError, match="invalid"):
        store.read_metadata("../secret")
