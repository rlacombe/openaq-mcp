import pytest
from mcp import Client

import openaq_mcp.server as server_module
from openaq_mcp.server import create_server


@pytest.mark.anyio
async def test_server_exposes_only_guarded_task_level_tools() -> None:
    async with Client(create_server()) as client:
        tools = await client.list_tools()

    assert [tool.name for tool in tools.tools] == [
        "plan_query",
        "run_query",
        "cancel_query",
        "inspect_result",
        "find_locations",
        "get_latest",
        "inspect_sensor",
        "get_measurements",
        "summarize_measurements",
        "resolve_parameter",
        "compare_locations",
        "summarize_available_data",
    ]
    assert all(tool.annotations for tool in tools.tools)
    annotations = {tool.name: tool.annotations for tool in tools.tools}
    assert annotations["plan_query"].read_only_hint is False
    assert annotations["run_query"].read_only_hint is False
    assert annotations["cancel_query"].read_only_hint is False
    assert all(
        annotation.read_only_hint
        for name, annotation in annotations.items()
        if name not in {"plan_query", "run_query", "cancel_query"}
    )


class EchoService:
    def __getattr__(self, name: str):
        def call(**arguments):
            return {
                "status": "ok",
                "data": {"method": name, "arguments": arguments},
                "meta": {},
                "provenance": {},
                "usage": {},
                "warnings": [],
            }

        return call

    def close(self) -> None:
        pass


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("tool_name", "arguments"),
    [
        (
            "plan_query",
            {
                "location_ids": [1, 2],
                "parameter_id": 2,
                "datetime_from": "2024-01-01T00:00:00Z",
                "datetime_to": "2024-02-01T00:00:00Z",
                "resolution": "day",
            },
        ),
        ("run_query", {"plan_id": "a" * 32}),
        ("cancel_query", {"plan_id": "a" * 32}),
        ("inspect_result", {"result_id": "a" * 32}),
        ("find_locations", {"iso": "US"}),
        ("get_latest", {"location_id": 1}),
        ("inspect_sensor", {"location_id": 1, "sensor_id": 10}),
        (
            "get_measurements",
            {
                "location_id": 1,
                "sensor_id": 10,
                "datetime_from": "2024-01-01T00:00:00Z",
                "datetime_to": "2024-01-02T00:00:00Z",
                "resolution": "hour",
            },
        ),
        (
            "summarize_measurements",
            {
                "location_id": 1,
                "sensor_id": 10,
                "datetime_from": "2024-01-01T00:00:00Z",
                "datetime_to": "2024-02-01T00:00:00Z",
                "group_by": "hour_of_day",
            },
        ),
        ("resolve_parameter", {"query": "PM2.5"}),
        ("compare_locations", {"location_ids": [1, 2], "parameter_id": 2}),
        ("summarize_available_data", {"parameter_id": 2, "iso": "US"}),
    ],
)
async def test_each_tool_is_callable_through_mcp(
    monkeypatch: pytest.MonkeyPatch,
    tool_name: str,
    arguments: dict[str, object],
) -> None:
    monkeypatch.setattr(server_module, "_service", EchoService())
    async with Client(create_server()) as client:
        result = await client.call_tool(tool_name, arguments)

    assert not result.is_error
    assert result.structured_content["status"] == "ok"
    assert result.structured_content["data"]["method"] == tool_name
