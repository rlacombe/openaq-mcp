from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from openaq_mcp.jobs import ResultStore
from openaq_mcp.policy import PolicyError
from openaq_mcp.service import OpenAQService


def location(location_id: int) -> dict[str, Any]:
    sensor_id = location_id * 10
    return {
        "id": location_id,
        "name": f"Location {location_id}",
        "timezone": "UTC",
        "country": {"id": 1, "code": "US", "name": "United States"},
        "coordinates": {"latitude": 40.0 + location_id, "longitude": -105.0},
        "isMonitor": location_id == 1,
        "provider": {"id": location_id, "name": f"Provider {location_id}"},
        "owner": {"id": location_id, "name": f"Owner {location_id}"},
        "instruments": [{"id": 1, "name": "Reference monitor"}],
        "licenses": [{"id": 1, "name": "License"}],
        "sensors": [
            {
                "id": sensor_id,
                "name": "pm25",
                "parameter": {
                    "id": 2,
                    "name": "pm25",
                    "displayName": "PM2.5",
                    "units": "µg/m³",
                },
            }
        ],
    }


class FakeAPI:
    calls: list[tuple[str, dict[str, Any]]]

    def __init__(self) -> None:
        self.calls = []

    def close(self) -> None:
        pass

    def get_location(self, location_id: int):
        self.calls.append(("location", {"location_id": location_id}))
        return {"results": [location(location_id)]}, False

    def get_sensor(self, sensor_id: int):
        self.calls.append(("sensor", {"sensor_id": sensor_id}))
        coverage = 90.0 if sensor_id == 10 else 70.0
        return (
            {
                "results": [
                    {
                        "id": sensor_id,
                        "name": "pm25",
                        "parameter": {"id": 2, "name": "pm25", "units": "µg/m³"},
                        "datetimeFirst": {"utc": "2020-01-01T00:00:00Z"},
                        "datetimeLast": {"utc": "2025-01-01T00:00:00Z"},
                        "coverage": {
                            "expectedCount": 100,
                            "observedCount": int(coverage),
                            "percentCoverage": coverage,
                        },
                        "summary": {"min": 1.0, "max": 50.0, "avg": 12.0},
                    }
                ]
            },
            False,
        )

    def get_measurements(self, **arguments: Any):
        self.calls.append(("measurements", arguments))
        return {"meta": {"found": 1}, "results": [{"value": 12.0}]}, False

    def list_parameters(self, parameter_type: str | None):
        self.calls.append(("parameters", {"parameter_type": parameter_type}))
        return (
            {
                "results": [
                    {
                        "id": 2,
                        "name": "pm25",
                        "displayName": "PM2.5",
                        "units": "µg/m³",
                        "parameterType": "pollutant",
                    },
                    {
                        "id": 100,
                        "name": "temperature",
                        "displayName": "Temperature",
                        "units": "c",
                        "parameterType": "meteorological",
                    },
                ]
            },
            False,
        )

    def list_countries(self, *, parameters_id: int, limit: int):
        self.calls.append(("countries", {"parameters_id": parameters_id, "limit": limit}))
        return (
            {
                "meta": {"found": 2},
                "results": [
                    {"id": 1, "code": "US", "name": "United States"},
                    {"id": 2, "code": "FR", "name": "France"},
                ],
            },
            False,
        )

    def find_locations(self, **arguments: Any):
        self.calls.append(("find_locations", arguments))
        return {"meta": {"found": 2}, "results": [location(1), location(2)]}, False


class FakeArchive:
    def close(self) -> None:
        pass


@pytest.fixture
def api() -> FakeAPI:
    return FakeAPI()


@pytest.fixture
def service(api: FakeAPI, tmp_path: Path) -> OpenAQService:
    return OpenAQService(api, FakeArchive(), ResultStore(tmp_path))  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("resolution", "expected_data", "expected_rollup"),
    [
        ("day", "days", None),
        ("month", "days", "monthly"),
        ("year", "years", None),
    ],
)
def test_measurement_resolution_uses_efficient_sdk_resource(
    service: OpenAQService,
    api: FakeAPI,
    resolution: str,
    expected_data: str,
    expected_rollup: str | None,
) -> None:
    result = service.get_measurements(
        location_id=1,
        sensor_id=10,
        datetime_from="2024-01-01T00:00:00Z",
        datetime_to="2025-01-01T00:00:00Z",
        resolution=resolution,
        max_results=10,
    )
    measurement_call = [call for call in api.calls if call[0] == "measurements"][0]
    assert measurement_call[1]["data"] == expected_data
    assert measurement_call[1]["rollup"] == expected_rollup
    assert result["provenance"]["source"] == "openaq-api"


def test_sensor_must_belong_to_location(service: OpenAQService) -> None:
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


def test_inspect_sensor_returns_coverage_and_provenance(service: OpenAQService) -> None:
    result = service.inspect_sensor(location_id=1, sensor_id=10)
    assert result["data"]["sensor"]["coverage"]["percentCoverage"] == 90.0
    assert result["provenance"]["provider"]["name"] == "Provider 1"
    assert result["usage"]["api_requests"] == 2


@pytest.mark.parametrize(
    ("group_by", "expected_data", "expected_rollup", "expected_limit"),
    [
        ("hour_of_day", "hours", "hourofday", 24),
        ("day_of_week", "hours", "dayofweek", 7),
        ("month_of_year", "days", "monthofyear", 12),
    ],
)
def test_summary_uses_bounded_server_side_rollup(
    service: OpenAQService,
    api: FakeAPI,
    group_by: str,
    expected_data: str,
    expected_rollup: str,
    expected_limit: int,
) -> None:
    result = service.summarize_measurements(
        location_id=1,
        sensor_id=10,
        datetime_from="2024-01-01T00:00:00Z",
        datetime_to="2024-12-31T00:00:00Z",
        group_by=group_by,
    )
    arguments = [call for call in api.calls if call[0] == "measurements"][0][1]
    assert (arguments["data"], arguments["rollup"], arguments["limit"]) == (
        expected_data,
        expected_rollup,
        expected_limit,
    )
    assert result["meta"]["groupBy"] == group_by


def test_resolve_parameter_normalizes_punctuation(service: OpenAQService) -> None:
    result = service.resolve_parameter(query="PM 2.5", parameter_type="pollutant", limit=5)
    assert [parameter["id"] for parameter in result["data"]] == [2]


def test_resolve_parameter_rejects_large_output(service: OpenAQService) -> None:
    with pytest.raises(PolicyError) as caught:
        service.resolve_parameter(query="pm", limit=11)
    assert caught.value.code == "PARAMETER_LIMIT_EXCEEDED"


def test_compare_locations_filters_by_coverage(service: OpenAQService) -> None:
    result = service.compare_locations(location_ids=[1, 2], parameter_id=2, minimum_coverage=80)
    assert len(result["data"][0]["sensors"]) == 1
    assert result["data"][1]["sensors"] == []
    assert result["usage"]["api_requests"] == 4


def test_compare_locations_caps_location_count(service: OpenAQService) -> None:
    with pytest.raises(PolicyError) as caught:
        service.compare_locations(location_ids=[1, 2, 3, 4, 5, 6], parameter_id=2)
    assert caught.value.code == "COMPARISON_SIZE_INVALID"


def test_availability_without_iso_lists_countries(service: OpenAQService) -> None:
    result = service.summarize_available_data(parameter_id=2)
    assert [country["code"] for country in result["data"]["countries"]] == ["US", "FR"]


def test_availability_with_iso_returns_bounded_facets(service: OpenAQService) -> None:
    result = service.summarize_available_data(parameter_id=2, iso="US", monitor=True)
    assert result["data"]["sampledLocations"] == 2
    assert result["data"]["providers"] == {"Provider 1": 1, "Provider 2": 1}
    assert len(result["data"]["locations"]) == 2


def test_find_locations_enforces_25km_radius_limit(service: OpenAQService) -> None:
    with pytest.raises(PolicyError) as too_large:
        service.find_locations(latitude=40.0, longitude=-105.0, radius_m=30_000)
    assert too_large.value.code == "RADIUS_EXCEEDED"
    assert too_large.value.suggestions[0]["selector"] == "bbox"

    with pytest.raises(PolicyError) as non_positive:
        service.find_locations(latitude=40.0, longitude=-105.0, radius_m=0)
    assert non_positive.value.code == "RADIUS_EXCEEDED"


def test_service_warns_on_low_rate_limit_headroom_and_stale_sensors(tmp_path: Path) -> None:
    class LowHeadroomAPI(FakeAPI):
        def get_location(self, location_id: int):
            loc = location(location_id)
            loc["datetimeLast"] = {"utc": "2020-01-01T00:00:00Z"}
            return {"results": [loc], "headers": {"xRatelimitRemaining": 3}}, False

        def get_latest(self, location_id: int):
            return {"results": [{"value": 10.0}], "headers": {"xRatelimitRemaining": 3}}, False

        def get_sensor(self, sensor_id: int):
            payload, hit = super().get_sensor(sensor_id)
            payload["results"][0]["datetimeLast"] = {"utc": "2020-01-01T00:00:00Z"}
            payload["headers"] = {"xRatelimitRemaining": 2}
            return payload, hit

    svc = OpenAQService(LowHeadroomAPI(), FakeArchive(), ResultStore(tmp_path))  # type: ignore[arg-type]
    latest = svc.get_latest(1)
    assert any("older than 30 days" in w for w in latest["warnings"])
    assert any("headroom is low" in w for w in latest["warnings"])

    inspected = svc.inspect_sensor(location_id=1, sensor_id=10)
    assert any("older than 30 days" in w for w in inspected["warnings"])
    assert any("headroom is low" in w for w in inspected["warnings"])

    from datetime import UTC, datetime

    from openaq_mcp.service import _staleness_warning

    assert _staleness_warning(
        "sensor",
        {"utc": "2026-05-01T00:00:00Z"},
        now=datetime(2026, 5, 2, tzinfo=UTC),
    ) == []


def test_daily_get_measurements_recovers_missing_history_from_s3_archive(tmp_path: Path) -> None:
    class SparseDailyAPI(FakeAPI):
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            super().__init__()
            self.rows = rows

        def get_measurements(self, **arguments: Any):
            self.calls.append(("measurements", arguments))
            return {"meta": {"found": len(self.rows)}, "results": self.rows}, False

    class RecoveringArchive:
        def __init__(
            self,
            *,
            fail_manifest: bool = False,
            empty_manifest: bool = False,
            recovered_rows: list[dict[str, Any]] | None = None,
            matched_by_parameter: bool = False,
        ) -> None:
            self.fail_manifest = fail_manifest
            self.empty_manifest = empty_manifest
            self.recovered_rows = recovered_rows if recovered_rows is not None else [
                {
                    "locationId": 1,
                    "sensorsId": 999,
                    "datetime": "2020-01-02T12:00:00Z",
                    "value": 15.0,
                    "parameter": "pm25",
                    "units": "µg/m³",
                    "source": "openaq-s3-archive",
                }
            ]
            self.last_matched_by_parameter = matched_by_parameter

        def close(self) -> None:
            pass

        def manifest(self, **kwargs: Any):
            if self.fail_manifest:
                raise PolicyError("ARCHIVE_BYTE_LIMIT_EXCEEDED", "too big", "bytes <= cap")
            return [] if self.empty_manifest else [object()]

        def measurements(self, **kwargs: Any):
            return [{"value": 10.0}], 10, 1, False

        def daily_means(self, **kwargs: Any):
            return self.recovered_rows, 20, 1

    # Full recovery from S3 when API returns 0 rows
    svc_full = OpenAQService(
        SparseDailyAPI([]),
        RecoveringArchive(matched_by_parameter=True),  # type: ignore[arg-type]
        ResultStore(tmp_path / "full"),
    )
    full = svc_full.get_measurements(
        location_id=1,
        sensor_id=10,
        datetime_from="2020-01-01T00:00:00Z",
        datetime_to="2020-01-03T00:00:00Z",
        resolution="day",
        max_results=10,
    )
    assert full["provenance"]["source"] == "openaq-s3-archive"
    assert full["usage"]["archive_objects"] == 1
    assert any("Recovered 1 missing historical daily" in w for w in full["warnings"])
    assert any("matched by pollutant name" in w for w in full["warnings"])

    # Partial merge when API has 1 day and S3 recovers another
    svc_partial = OpenAQService(
        SparseDailyAPI([{"datetime": "2020-01-01T12:00:00Z", "value": 10.0}]),
        RecoveringArchive(),  # type: ignore[arg-type]
        ResultStore(tmp_path / "partial"),
    )
    partial = svc_partial.get_measurements(
        location_id=1,
        sensor_id=10,
        datetime_from="2020-01-01T00:00:00Z",
        datetime_to="2020-01-03T00:00:00Z",
        resolution="day",
        max_results=10,
    )
    assert partial["provenance"]["source"] == "openaq-api+openaq-s3-archive"
    assert len(partial["data"]) == 2

    # Graceful warning if archive recovery exceeds policy cap
    svc_capped = OpenAQService(
        SparseDailyAPI([]),
        RecoveringArchive(fail_manifest=True),  # type: ignore[arg-type]
        ResultStore(tmp_path / "capped"),
    )
    capped = svc_capped.get_measurements(
        location_id=1,
        sensor_id=10,
        datetime_from="2020-01-01T00:00:00Z",
        datetime_to="2020-01-03T00:00:00Z",
        resolution="day",
        max_results=10,
    )
    assert any("Skipped S3 daily recovery" in w for w in capped["warnings"])

    # Raw archive parameter-name fallback warning
    raw_fallback = svc_full.get_measurements(
        location_id=1,
        sensor_id=10,
        datetime_from="2020-01-01T00:00:00Z",
        datetime_to="2020-03-01T00:00:00Z",
        resolution="raw",
        max_results=10,
    )
    assert any("matched by pollutant name" in w for w in raw_fallback["warnings"])
