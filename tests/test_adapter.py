from __future__ import annotations

from typing import Any

import httpx
import pytest
from openaq import OpenAQ
from openaq._sync.transport import Transport

from openaq_mcp.cache import ResponseCache
from openaq_mcp.openaq_adapter import OpenAQAdapter


class Resource:
    def __init__(self, response: dict[str, Any]) -> None:
        self.response = response
        self.calls: list[dict[str, Any]] = []

    def list(self, **arguments: Any) -> dict[str, Any]:
        self.calls.append(arguments)
        return self.response


class Client:
    def __init__(self) -> None:
        self.measurements = Resource({"meta": {"found": 1}, "results": [{"value": 1.0}]})
        self.parameters = Resource({"results": [{"id": 2, "name": "pm25"}]})
        self.countries = Resource({"results": [{"id": 1, "code": "US"}]})
        self.closed = False

    def close(self) -> None:
        self.closed = True


def test_measurement_rollup_is_forwarded_and_cached(tmp_path) -> None:
    client = Client()
    adapter = OpenAQAdapter(
        ResponseCache(tmp_path / "cache.sqlite3"),
        client=client,  # type: ignore[arg-type]
    )
    arguments = {
        "sensor_id": 10,
        "data": "hours",
        "rollup": "dayofweek",
        "datetime_from": "2024-01-01T00:00:00+00:00",
        "datetime_to": "2024-02-01T00:00:00+00:00",
        "limit": 7,
    }

    first, first_hit = adapter.get_measurements(**arguments)
    second, second_hit = adapter.get_measurements(**arguments)

    assert first == second
    assert not first_hit
    assert second_hit
    assert len(client.measurements.calls) == 1
    assert client.measurements.calls[0]["rollup"] == "dayofweek"


def test_parameter_catalog_cache_is_scoped_by_type(tmp_path) -> None:
    client = Client()
    adapter = OpenAQAdapter(
        ResponseCache(tmp_path / "cache.sqlite3"),
        client=client,  # type: ignore[arg-type]
    )

    adapter.list_parameters("pollutant")
    adapter.list_parameters("pollutant")
    adapter.list_parameters("meteorological")

    assert [call["parameter_type"] for call in client.parameters.calls] == [
        "pollutant",
        "meteorological",
    ]


@pytest.mark.parametrize(
    ("data", "rollup", "expected_path"),
    [
        ("days", "monthly", "/v3/sensors/10/days/monthly"),
        ("years", None, "/v3/sensors/10/years"),
        ("hours", "dayofweek", "/v3/sensors/10/hours/dayofweek"),
    ],
)
def test_adapter_and_official_sdk_build_expected_measurement_endpoint(
    tmp_path,
    data: str,
    rollup: str | None,
    expected_path: str,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            request=request,
            headers={
                "x-ratelimit-limit": "60",
                "x-ratelimit-remaining": "59",
                "x-ratelimit-used": "1",
                "x-ratelimit-reset": "60",
            },
            json={
                "meta": {
                    "name": "openaq-api",
                    "website": "/",
                    "page": 1,
                    "limit": 12,
                    "found": 0,
                },
                "results": [],
            },
        )

    transport = Transport()
    transport.client.close()
    transport.client = httpx.Client(transport=httpx.MockTransport(handler))
    sdk = OpenAQ(base_url="https://example.test/v3", _transport=transport)
    adapter = OpenAQAdapter(ResponseCache(tmp_path / "cache.sqlite3"), client=sdk)
    try:
        payload, cache_hit = adapter.get_measurements(
            sensor_id=10,
            data=data,
            rollup=rollup,
            datetime_from="2024-01-01T00:00:00Z",
            datetime_to="2024-12-31T00:00:00Z",
            limit=12,
        )
    finally:
        adapter.close()

    assert not cache_hit
    assert requests[0].url.path == expected_path
    assert requests[0].url.params["limit"] == "12"
    assert payload["headers"]["xRatelimitRemaining"] == 59
