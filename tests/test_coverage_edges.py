from __future__ import annotations

import gzip
import runpy
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

import openaq_mcp.openaq_adapter as adapter_module
import openaq_mcp.server as server_module
from openaq_mcp import jobs as jobs_module
from openaq_mcp.archive import ArchiveClient, ArchiveObject
from openaq_mcp.cache import ResponseCache, default_cache_path
from openaq_mcp.jobs import QueryJobs, ResultStore
from openaq_mcp.openaq_adapter import OpenAQAdapter, _to_dict
from openaq_mcp.policy import (
    MAX_BULK_API_REQUESTS,
    Backend,
    PolicyError,
    plan_bulk_window,
    plan_measurement_query,
    validate_summary_query,
)
from openaq_mcp.service import OpenAQService, _coverage_percent, error_response


class Resource:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    def list(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(("list", kwargs))
        return {"results": []}

    def get(self, resource_id: int) -> dict[str, Any]:
        self.calls.append(("get", resource_id))
        return {"results": [{"id": resource_id}]}

    def latest(self, resource_id: int) -> dict[str, Any]:
        self.calls.append(("latest", resource_id))
        return {"results": [{"locationsId": resource_id}]}


class SDK:
    def __init__(self) -> None:
        self.locations = Resource()
        self.sensors = Resource()
        self.parameters = Resource()
        self.countries = Resource()
        self.measurements = Resource()
        self.closed = False

    def close(self) -> None:
        self.closed = True


def test_adapter_all_resources_and_response_shapes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Model:
        def model_dump(self, **kwargs: Any) -> dict[str, Any]:
            return {"model": kwargs}

    class JsonText:
        def json(self) -> str:
            return '{"text": true}'

    class JsonDict:
        def json(self) -> dict[str, bool]:
            return {"dict": True}

    assert _to_dict(Model())["model"]["by_alias"]
    assert _to_dict(JsonText()) == {"text": True}
    assert _to_dict(JsonDict()) == {"dict": True}
    assert _to_dict({"raw": True}) == {"raw": True}
    with pytest.raises(TypeError):
        _to_dict(object())

    sdk = SDK()
    adapter = OpenAQAdapter(ResponseCache(tmp_path / "cache.sqlite3"), sdk)  # type: ignore[arg-type]
    adapter.find_locations(
        iso="US",
        bbox=None,
        coordinates=None,
        radius=None,
        parameters_id=2,
        monitor=True,
        limit=5,
    )
    adapter.get_location(1)
    adapter.get_latest(1)
    adapter.get_sensor(10)
    adapter.list_countries(parameters_id=2, limit=3)
    adapter.close()
    assert sdk.closed
    assert sdk.locations.calls[0][1]["iso"] == "US"

    lazy_sdk = SDK()
    monkeypatch.setattr(adapter_module, "OpenAQ", lambda **_kwargs: lazy_sdk)
    lazy = OpenAQAdapter(ResponseCache(tmp_path / "lazy.sqlite3"))
    assert lazy.client is lazy_sdk
    lazy.close()


def test_cache_default_paths(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    configured = tmp_path / "configured.sqlite3"
    monkeypatch.setenv("OPENAQ_MCP_CACHE_PATH", str(configured))
    assert default_cache_path() == configured
    monkeypatch.delenv("OPENAQ_MCP_CACHE_PATH")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    assert default_cache_path() == tmp_path / ".cache/openaq-mcp/cache.sqlite3"
    assert ResponseCache(tmp_path / "empty.sqlite3").get("missing") is None


def _xml(contents: str, *, truncated: bool, token: str | None = None) -> bytes:
    token_xml = f"<NextContinuationToken>{token}</NextContinuationToken>" if token else ""
    return (
        '<?xml version="1.0"?><ListBucketResult '
        'xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"<IsTruncated>{str(truncated).lower()}</IsTruncated>{contents}{token_xml}</ListBucketResult>"
    ).encode()


def test_archive_pagination_limits_and_inline_rows() -> None:
    calls = 0

    def paginated(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        prefix = request.url.params["prefix"]
        if calls == 1:
            body = _xml("", truncated=True, token="next")
        else:
            contents = (
                f"<Contents><Key>{prefix}ignore.txt</Key><Size>1</Size></Contents>"
                f"<Contents><Key>{prefix}location-1-20240101.csv.gz</Key><Size>10</Size></Contents>"
            )
            body = _xml(contents, truncated=False)
        return httpx.Response(200, content=body)

    archive = ArchiveClient(httpx.Client(transport=httpx.MockTransport(paginated)))
    manifest = archive.manifest(
        location_id=1,
        timezone="UTC",
        start=datetime(2024, 1, 1, tzinfo=UTC),
        end=datetime(2024, 1, 2, tzinfo=UTC),
    )
    assert len(manifest) == 1
    assert calls == 2

    with pytest.raises(PolicyError) as objects:
        archive.manifest(
            location_id=1,
            timezone="UTC",
            start=datetime(2024, 1, 1, tzinfo=UTC),
            end=datetime(2024, 1, 2, tzinfo=UTC),
            max_objects=0,
        )
    assert objects.value.code == "ARCHIVE_OBJECT_LIMIT_EXCEEDED"
    with pytest.raises(PolicyError) as size:
        archive.manifest(
            location_id=1,
            timezone="UTC",
            start=datetime(2024, 1, 1, tzinfo=UTC),
            end=datetime(2024, 1, 2, tzinfo=UTC),
            max_bytes=1,
        )
    assert size.value.code == "ARCHIVE_BYTE_LIMIT_EXCEEDED"

    missing_token = ArchiveClient(
        httpx.Client(
            transport=httpx.MockTransport(
                lambda _: httpx.Response(200, content=_xml("", truncated=True))
            )
        )
    )
    with pytest.raises(RuntimeError, match="continuation"):
        missing_token._list_prefix("prefix")

    csv_data = (
        "location_id,sensor_id,location,datetime,lat,lon,parameter,unit,value\n"
        "1,99,A,,1,2,pm25,u,1\n"
        "1,98,A,2024-01-01T00:00:00Z,1,2,pm25,u,1\n"
        "1,99,A,2023-12-31T00:00:00Z,1,2,pm25,u,1\n"
        "1,99,A,2024-01-01T00:00:00Z,1,2,pm25,u,2\n"
        "1,99,A,2024-01-01T01:00:00Z,1,2,pm25,u,3\n"
    )
    compressed = gzip.compress(csv_data.encode())
    rows_client = ArchiveClient(
        httpx.Client(
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=compressed))
        )
    )
    rows, downloaded, objects_count, truncated = rows_client.measurements(
        manifest=[ArchiveObject("one.csv.gz", len(compressed))],
        sensor_id=99,
        start=datetime(2024, 1, 1, tzinfo=UTC),
        end=datetime(2024, 1, 2, tzinfo=UTC),
        max_results=1,
    )
    assert len(rows) == 1
    assert downloaded == len(compressed)
    assert objects_count == 1
    assert truncated
    complete_rows, _, _, complete = rows_client.measurements(
        manifest=[ArchiveObject("one.csv.gz", len(compressed))],
        sensor_id=99,
        start=datetime(2024, 1, 1, tzinfo=UTC),
        end=datetime(2024, 1, 2, tzinfo=UTC),
        max_results=10,
    )
    assert len(complete_rows) == 2
    assert not complete

    owned = ArchiveClient()
    owned.close()


@pytest.mark.parametrize(
    ("kwargs", "code"),
    [
        (
            {
                "datetime_from": "bad",
                "datetime_to": "2024-01-02T00:00:00Z",
                "resolution": "raw",
                "max_results": 1,
            },
            "INVALID_TIMESTAMP",
        ),
        (
            {
                "datetime_from": "2024-01-01T00:00:00Z",
                "datetime_to": "2024-01-01T00:00:00Z",
                "resolution": "raw",
                "max_results": 1,
            },
            "INVALID_INTERVAL",
        ),
        (
            {
                "datetime_from": "2024-01-01T00:00:00Z",
                "datetime_to": "2024-01-02T00:00:00Z",
                "resolution": "raw",
                "max_results": 0,
            },
            "RESULT_LIMIT_EXCEEDED",
        ),
        (
            {
                "datetime_from": "2024-01-01T00:00:00Z",
                "datetime_to": "2024-01-02T00:00:00Z",
                "resolution": "minute",
                "max_results": 1,
            },
            "INVALID_RESOLUTION",
        ),
    ],
)
def test_inline_policy_rejections(kwargs: dict[str, Any], code: str) -> None:
    with pytest.raises(PolicyError) as caught:
        plan_measurement_query(**kwargs)
    assert caught.value.code == code


def test_more_policy_rejections() -> None:
    short = plan_bulk_window(
        datetime_from="2024-01-01T00:00:00Z",
        datetime_to="2024-01-02T00:00:00Z",
        resolution="raw",
    )
    assert short.segments[0].backend is Backend.API
    with pytest.raises(PolicyError) as archive:
        plan_measurement_query(
            datetime_from="2020-01-01T00:00:00Z",
            datetime_to="2022-01-01T00:00:00Z",
            resolution="raw",
            max_results=1,
            now=datetime(2026, 1, 1, tzinfo=UTC),
        )
    assert archive.value.code == "ARCHIVE_INTERVAL_EXCEEDED"

    for kwargs, code in [
        (
            {
                "datetime_from": "2024-01-02T00:00:00Z",
                "datetime_to": "2024-01-01T00:00:00Z",
                "resolution": "raw",
            },
            "INVALID_INTERVAL",
        ),
        (
            {
                "datetime_from": "2024-01-01T00:00:00Z",
                "datetime_to": "2024-01-02T00:00:00Z",
                "resolution": "minute",
            },
            "INVALID_RESOLUTION",
        ),
        (
            {
                "datetime_from": "2020-01-01T00:00:00Z",
                "datetime_to": "2022-01-01T00:00:00Z",
                "resolution": "hour",
            },
            "API_INTERVAL_EXCEEDED",
        ),
    ]:
        with pytest.raises(PolicyError) as caught:
            plan_bulk_window(**kwargs)
        assert caught.value.code == code

    with pytest.raises(PolicyError) as interval:
        validate_summary_query(
            datetime_from="2024-01-02T00:00:00Z",
            datetime_to="2024-01-01T00:00:00Z",
            group_by="day_of_week",
        )
    assert interval.value.code == "INVALID_INTERVAL"
    with pytest.raises(PolicyError) as group:
        validate_summary_query(
            datetime_from="2024-01-01T00:00:00Z",
            datetime_to="2024-01-02T00:00:00Z",
            group_by="invalid",
        )
    assert group.value.code == "INVALID_SUMMARY_GROUP"

    with pytest.raises(PolicyError) as future:
        plan_bulk_window(
            datetime_from="2026-01-01T00:00:00Z",
            datetime_to="2027-01-01T00:00:00Z",
            resolution="raw",
            now=datetime(2026, 1, 1, tzinfo=UTC),
        )
    assert future.value.code == "RECENT_RAW_INTERVAL_EXCEEDED"


class ServiceAPI:
    def __init__(self, location: dict[str, Any] | None = None) -> None:
        self.location = location or {
            "id": 1,
            "name": "A",
            "timezone": "UTC",
            "provider": {"name": "P"},
            "licenses": [],
            "sensors": [{"id": 10, "parameter": {"id": 2}}],
        }

    def close(self) -> None:
        pass

    def get_location(self, location_id: int):
        return {"results": [self.location]}, False

    def get_latest(self, location_id: int):
        return {"results": [{"value": 1}], "headers": {}}, False

    def get_sensor(self, sensor_id: int):
        return {"results": [{"id": sensor_id, "coverage": {"percentComplete": 50}}]}, False

    def get_measurements(self, **kwargs: Any):
        return {"results": [{"value": 1}, {"value": 2}], "meta": {}, "headers": {}}, False

    def list_parameters(self, parameter_type: str | None):
        return {
            "results": [
                {"id": 1, "name": "pm25extra", "displayName": "PM2.5 extra"},
                {"id": 2, "name": "xpm25x", "displayName": ""},
                {"id": 3, "name": "ozone", "displayName": "Ozone"},
            ]
        }, False

    def list_countries(self, **kwargs: Any):
        return {"results": []}, True

    def find_locations(self, **kwargs: Any):
        return {"results": [self.location], "meta": {}, "headers": {}}, False


class ServiceArchive:
    def close(self) -> None:
        pass

    def manifest(self, **kwargs: Any) -> list[ArchiveObject]:
        return [ArchiveObject("x", 5)]

    def measurements(self, **kwargs: Any):
        return [{"value": 1}], 5, 1, False


def test_service_edge_paths(tmp_path: Path) -> None:
    service = OpenAQService(ServiceAPI(), ServiceArchive(), ResultStore(tmp_path))  # type: ignore[arg-type]
    assert service.get_latest(1)["data"]
    assert _coverage_percent({"coverage": {"percentComplete": 50}}) == 50
    assert _coverage_percent({}) is None

    for arguments, code in [
        ({}, "GEOGRAPHY_REQUIRED"),
        ({"iso": "US", "bbox": [1, 2, 3, 4]}, "GEOGRAPHY_REQUIRED"),
        ({"bbox": [1, 2]}, "INVALID_BBOX"),
        ({"latitude": 1.0}, "INCOMPLETE_RADIUS_SEARCH"),
        ({"iso": "US", "limit": 101}, "LOCATION_LIMIT_EXCEEDED"),
    ]:
        with pytest.raises(PolicyError) as caught:
            service.find_locations(**arguments)
        assert caught.value.code == code
    assert service.find_locations(bbox=[1, 2, 3, 4])["data"]
    assert service.find_locations(latitude=1, longitude=2, radius_m=100)["data"]

    with pytest.raises(PolicyError) as sensor:
        service.inspect_sensor(location_id=1, sensor_id=999)
    assert sensor.value.code == "SENSOR_LOCATION_MISMATCH"
    with pytest.raises(PolicyError) as summary:
        service.summarize_measurements(
            location_id=1,
            sensor_id=999,
            datetime_from="2024-01-01T00:00:00Z",
            datetime_to="2024-01-02T00:00:00Z",
            group_by="day_of_week",
        )
    assert summary.value.code == "SENSOR_LOCATION_MISMATCH"

    historical = service.get_measurements(
        location_id=1,
        sensor_id=10,
        datetime_from="2020-01-01T00:00:00Z",
        datetime_to="2020-03-01T00:00:00Z",
        resolution="raw",
        max_results=2,
    )
    assert historical["provenance"]["source"] == Backend.ARCHIVE.value
    inline = service.get_measurements(
        location_id=1,
        sensor_id=10,
        datetime_from="2024-01-01T00:00:00Z",
        datetime_to="2024-01-02T00:00:00Z",
        resolution="raw",
        max_results=1,
    )
    assert inline["meta"]["truncated"]

    for query, parameter_type, code in [
        ("", None, "PARAMETER_QUERY_REQUIRED"),
        ("pm", "invalid", "INVALID_PARAMETER_TYPE"),
    ]:
        with pytest.raises(PolicyError) as caught:
            service.resolve_parameter(query=query, parameter_type=parameter_type)
        assert caught.value.code == code
    assert [item["id"] for item in service.resolve_parameter(query="pm25")["data"]] == [1, 2]
    assert service.resolve_parameter(query="missing")["warnings"]

    with pytest.raises(PolicyError) as coverage:
        service.compare_locations(location_ids=[1, 2], parameter_id=2, minimum_coverage=101)
    assert coverage.value.code == "INVALID_MINIMUM_COVERAGE"
    service.close()


def test_service_delegates_jobs_and_rejects_missing_resources(tmp_path: Path) -> None:
    service = OpenAQService(ServiceAPI(), ServiceArchive(), ResultStore(tmp_path))  # type: ignore[arg-type]
    service.jobs = SimpleNamespace(
        plan_query=lambda **kwargs: {"operation": "plan", **kwargs},
        run_query=lambda **kwargs: {"operation": "run", **kwargs},
        cancel_query=lambda **kwargs: {"operation": "cancel", **kwargs},
        inspect_result=lambda **kwargs: {"operation": "inspect", **kwargs},
        close=lambda: None,
    )
    assert (
        service.plan_query(
            location_ids=[1],
            parameter_id=2,
            datetime_from="2024-01-01T00:00:00Z",
            datetime_to="2024-01-02T00:00:00Z",
            resolution="day",
        )["operation"]
        == "plan"
    )
    assert service.run_query(plan_id="x")["operation"] == "run"
    assert service.cancel_query(plan_id="x")["operation"] == "cancel"
    assert service.inspect_result(result_id="x")["operation"] == "inspect"

    empty = ServiceAPI()
    empty.get_location = lambda location_id: ({"results": []}, False)  # type: ignore[method-assign]
    missing = OpenAQService(empty, ServiceArchive(), ResultStore(tmp_path / "missing"))  # type: ignore[arg-type]
    with pytest.raises(PolicyError) as caught:
        missing.get_latest(1)
    assert caught.value.code == "NOT_FOUND"


def test_archive_requires_timezone_and_error_envelopes(tmp_path: Path) -> None:
    location = {
        "id": 1,
        "timezone": None,
        "sensors": [{"id": 10, "parameter": {"id": 2}}],
    }
    service = OpenAQService(ServiceAPI(location), ServiceArchive(), ResultStore(tmp_path))  # type: ignore[arg-type]
    with pytest.raises(PolicyError) as caught:
        service.get_measurements(
            location_id=1,
            sensor_id=10,
            datetime_from="2020-01-01T00:00:00Z",
            datetime_to="2020-03-01T00:00:00Z",
            resolution="raw",
        )
    assert caught.value.code == "TIMEZONE_UNAVAILABLE"

    policy = error_response(PolicyError("CODE", "message", "rule"))
    assert policy["error"]["code"] == "CODE"
    upstream = RuntimeError("boom")
    upstream.reset = 12  # type: ignore[attr-defined]
    assert error_response(upstream)["error"]["retry_after_seconds"] == 12


def test_server_lifecycle_and_error_conversion(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    service = OpenAQService(ServiceAPI(), ServiceArchive(), ResultStore(tmp_path))  # type: ignore[arg-type]
    monkeypatch.setattr(server_module, "_service", service)
    assert server_module.get_service() is service
    server_module.close_service()
    assert server_module._service is None

    monkeypatch.setattr(server_module, "get_service", lambda: SimpleNamespace(fail=lambda: 1 / 0))
    response = __import__("asyncio").run(server_module._call("fail"))
    assert response["status"] == "error"

    fake_server = SimpleNamespace(run=lambda **kwargs: setattr(fake_server, "transport", kwargs))
    monkeypatch.setattr(server_module, "create_server", lambda: fake_server)
    server_module.main()
    assert fake_server.transport == {"transport": "stdio"}


def test_server_lazy_construction_and_module_entrypoint(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(server_module, "_service", None)
    monkeypatch.setattr(server_module, "ResponseCache", lambda: object())
    monkeypatch.setattr(server_module, "OpenAQAdapter", lambda cache: ServiceAPI())
    monkeypatch.setattr(server_module, "ArchiveClient", lambda cache=None: ServiceArchive())
    monkeypatch.setattr(
        server_module,
        "OpenAQService",
        lambda api, archive: SimpleNamespace(api=api, archive=archive, close=lambda: None),
    )
    assert server_module.get_service().api
    server_module.close_service()

    from mcp.server.mcpserver import MCPServer

    monkeypatch.setattr(MCPServer, "run", lambda self, **kwargs: None)
    with pytest.warns(RuntimeWarning, match="found in sys.modules"):
        runpy.run_module("openaq_mcp.server", run_name="__main__")


class JobAPI:
    def __init__(self, location: dict[str, Any] | None, pages: list[dict[str, Any]] | None = None):
        self.location = location
        self.pages = pages or []

    def get_location(self, location_id: int):
        return {"results": [] if self.location is None else [self.location]}, False

    def get_measurements(self, **kwargs: Any):
        return self.pages[kwargs["page"] - 1], False


class JobArchive:
    def __init__(self) -> None:
        self.manifests = 0

    def manifest(self, **kwargs: Any) -> list[ArchiveObject]:
        self.manifests += 1
        return [ArchiveObject("one", 7)]

    def measurements_for_sensors(self, *, emit: Any, **kwargs: Any):
        emit(
            {
                "locationId": 1,
                "sensorsId": 10,
                "datetime": "2020-01-01T00:00:00Z",
                "value": 1,
                "parameter": "pm25",
                "units": "u",
                "coordinates": {"latitude": 1, "longitude": 2},
            }
        )
        return 7, 1, 1


def _stored_plan(
    store: ResultStore,
    *,
    backend: Backend = Backend.API,
    timezone: str | None = "UTC",
    planning_requests: int = 0,
    status: str = "planned",
) -> dict[str, Any]:
    plan = store.create_plan(
        {
            "query": {"resolution": "day"},
            "targets": [
                {
                    "location_id": 1,
                    "timezone": timezone,
                    "sensor_ids": [10],
                    "licenses": [],
                }
            ],
            "segments": [
                {
                    "backend": backend.value,
                    "start": "2020-01-01T00:00:00Z",
                    "end": "2020-01-02T00:00:00Z",
                }
            ],
            "estimate": {"archive_bytes_ceiling": 100},
            "planning_usage": {"api_requests": planning_requests},
            "warnings": [],
        }
    )
    if status != "planned":
        plan["status"] = status
        store.write_metadata(plan["plan_id"], plan)
    return plan


def test_job_environment_and_planning_rejections(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    result_root = tmp_path / "results"
    monkeypatch.setenv("OPENAQ_MCP_RESULT_DIR", str(result_root))
    assert ResultStore().root == result_root
    monkeypatch.delenv("OPENAQ_MCP_RESULT_DIR")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    assert ResultStore().root == tmp_path / ".cache/openaq-mcp/results"

    monkeypatch.setenv("OPENAQ_MCP_MAX_ARCHIVE_BYTES", "0")
    with pytest.raises(PolicyError) as budget:
        jobs_module._archive_budget()
    assert budget.value.code == "INVALID_ARCHIVE_BUDGET"
    monkeypatch.delenv("OPENAQ_MCP_MAX_ARCHIVE_BYTES")

    store = ResultStore(tmp_path / "store")
    with pytest.raises(PolicyError) as missing:
        store.read_metadata("a" * 32)
    assert missing.value.code == "RESULT_NOT_FOUND"
    assert jobs_module._results({"results": "bad"}) == []

    no_location = QueryJobs(JobAPI(None), JobArchive(), store)  # type: ignore[arg-type]
    with pytest.raises(PolicyError) as empty:
        no_location.plan_query(
            location_ids=[],
            parameter_id=2,
            datetime_from="2020-01-01T00:00:00Z",
            datetime_to="2020-01-02T00:00:00Z",
            resolution="day",
        )
    assert empty.value.code == "BULK_LOCATION_LIMIT_EXCEEDED"
    with pytest.raises(PolicyError) as absent:
        no_location.plan_query(
            location_ids=[1],
            parameter_id=2,
            datetime_from="2020-01-01T00:00:00Z",
            datetime_to="2020-01-02T00:00:00Z",
            resolution="day",
        )
    assert absent.value.code == "NOT_FOUND"

    no_sensor_location = {"id": 1, "timezone": "UTC", "sensors": []}
    no_sensor = QueryJobs(JobAPI(no_sensor_location), JobArchive(), store)  # type: ignore[arg-type]
    with pytest.raises(PolicyError) as sensors:
        no_sensor.plan_query(
            location_ids=[1],
            parameter_id=2,
            datetime_from="2020-01-01T00:00:00Z",
            datetime_to="2020-01-02T00:00:00Z",
            resolution="day",
        )
    assert sensors.value.code == "NO_MATCHING_SENSORS"

    historical_location = {
        "id": 1,
        "timezone": "UTC",
        "sensors": [{"id": 10, "parameter": {"id": 2}}],
    }
    historical = QueryJobs(JobAPI(historical_location), JobArchive(), store)  # type: ignore[arg-type]
    with pytest.raises(PolicyError) as objects:
        historical.plan_query(
            location_ids=[1, 2],
            parameter_id=2,
            datetime_from="2017-01-01T00:00:00Z",
            datetime_to="2024-01-01T00:00:00Z",
            resolution="raw",
        )
    assert objects.value.code == "BULK_ARCHIVE_OBJECT_LIMIT_EXCEEDED"


def test_job_execution_archive_pagination_and_failure_cleanup(tmp_path: Path) -> None:
    store = ResultStore(tmp_path)
    archive = JobArchive()
    archive_plan = _stored_plan(store, backend=Backend.ARCHIVE)
    jobs = QueryJobs(JobAPI({}), archive, store)  # type: ignore[arg-type]
    completed = jobs.run_query(plan_id=archive_plan["plan_id"])
    assert completed["data"]["output"]["rows"] == 1
    assert completed["usage"]["archive_objects"] == 1
    assert jobs.run_query(plan_id=archive_plan["plan_id"])["data"]["status"] == "complete"

    invalid = _stored_plan(store, status="running")
    with pytest.raises(PolicyError) as state:
        jobs.run_query(plan_id=invalid["plan_id"])
    assert state.value.code == "PLAN_STATE_INVALID"

    no_timezone = _stored_plan(store, backend=Backend.ARCHIVE, timezone=None)
    with pytest.raises(PolicyError) as timezone:
        jobs.run_query(plan_id=no_timezone["plan_id"])
    assert timezone.value.code == "TIMEZONE_UNAVAILABLE"
    assert not (tmp_path / f"{no_timezone['plan_id']}.csv.tmp").exists()

    rows = [
        {
            "datetime": "2020-01-01T00:00:00Z",
            "value": 1,
            "sensorId": 10,
            "locationsId": 1,
        }
    ] * 1000
    pages = [
        {"results": rows, "meta": {"found": 1001}},
        {"results": [{"date": {"local": "2020-01-02"}}], "meta": {"found": 1001}},
    ]
    page_plan = _stored_plan(store)
    paged = QueryJobs(JobAPI({}, pages), archive, store)  # type: ignore[arg-type]
    result = paged.run_query(plan_id=page_plan["plan_id"])
    assert result["data"]["output"]["rows"] == 1001

    exhausted = _stored_plan(store, planning_requests=MAX_BULK_API_REQUESTS)
    with pytest.raises(PolicyError) as api_budget:
        paged.run_query(plan_id=exhausted["plan_id"])
    assert api_budget.value.code == "BULK_API_BUDGET_EXCEEDED"
    assert not (tmp_path / f"{exhausted['plan_id']}.csv.tmp").exists()
