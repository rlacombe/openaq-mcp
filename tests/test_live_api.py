import os

import pytest
from mcp import Client

import openaq_mcp.server as server_module
from openaq_mcp.server import create_server

pytestmark = pytest.mark.skipif(
    os.getenv("LIVE_OPENAQ_API_TESTS") != "1",
    reason="set LIVE_OPENAQ_API_TESTS=1 and OPENAQ_API_KEY to query the live API",
)


@pytest.mark.anyio
async def test_small_live_api_workflow(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    assert os.getenv("OPENAQ_API_KEY"), "OPENAQ_API_KEY is required for the live API test"
    monkeypatch.setenv("OPENAQ_MCP_CACHE_PATH", str(tmp_path / "live-api.sqlite3"))
    monkeypatch.setenv("OPENAQ_MCP_RESULT_DIR", str(tmp_path / "results"))
    server_module.close_service()

    try:
        async with Client(create_server()) as client:
            parameter_result = await client.call_tool(
                "resolve_parameter",
                {"query": "PM10", "parameter_type": "pollutant", "limit": 3},
            )
            parameter = parameter_result.structured_content
            assert parameter["status"] == "ok"
            assert any(item["name"] == "pm10" for item in parameter["data"])

            measurement_result = await client.call_tool(
                "get_measurements",
                {
                    "location_id": 2178,
                    "sensor_id": 3919,
                    "datetime_from": "2022-05-03T00:00:00Z",
                    "datetime_to": "2022-05-04T00:00:00Z",
                    "resolution": "hour",
                    "max_results": 5,
                },
            )
            measurements = measurement_result.structured_content
            assert measurements["status"] == "ok"
            assert 1 <= len(measurements["data"]) <= 5
            assert all(item["parameter"]["name"] == "pm10" for item in measurements["data"])
            assert measurements["usage"]["api_requests"] <= 2

            plan_result = await client.call_tool(
                "plan_query",
                {
                    "location_ids": [2178],
                    "parameter_id": 1,
                    "datetime_from": "2022-05-03T00:00:00Z",
                    "datetime_to": "2022-05-04T00:00:00Z",
                    "resolution": "hour",
                },
            )
            plan = plan_result.structured_content
            assert plan["status"] == "ok"
            assert plan["data"]["estimate"]["sensors"] >= 1

            run_result = await client.call_tool(
                "run_query", {"plan_id": plan["data"]["plan_id"]}
            )
            completed = run_result.structured_content
            assert completed["status"] == "ok"
            assert completed["data"]["status"] == "complete"
            assert completed["data"]["output"]["rows"] >= 1

            inspect_result = await client.call_tool(
                "inspect_result", {"result_id": plan["data"]["plan_id"]}
            )
            assert inspect_result.structured_content["data"]["status"] == "complete"
    finally:
        server_module.close_service()
