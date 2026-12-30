from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from openaq import OpenAQ

from openaq_mcp.cache import ResponseCache
from openaq_mcp.openaq_adapter import (
    OpenAQAdapter,
    _BoundedOpenAQTransport,
    _date_bounds,
    _header_value,
)
from openaq_mcp.policy import PolicyError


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


class FakeHTTPError(Exception):
    def __init__(self, status_code: int | None, headers: Any = None) -> None:
        super().__init__(f"HTTP {status_code}")
        self.status_code = status_code
        self.headers = headers


class FakeRateLimitError(Exception):
    pass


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
        ("days", None, "/v3/sensors/10/days"),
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

    transport = _BoundedOpenAQTransport()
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
    if data == "days" and rollup is None:
        assert requests[0].url.params["date_from"] == "2024-01-01"
        assert requests[0].url.params["date_to"] == "2024-12-30"
        assert "datetime_from" not in requests[0].url.params
    assert payload["headers"]["xRatelimitRemaining"] == 59


def test_date_bounds_and_header_value_helpers() -> None:
    assert _date_bounds("2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z") == (
        "2024-01-01",
        "2024-01-01",
    )
    assert _date_bounds("2024-01-01T06:00:00Z", "2024-01-01T18:00:00Z") == (
        "2024-01-01",
        "2024-01-01",
    )
    assert _date_bounds("2024-01-01T12:00:00Z", "2024-01-02T00:00:00Z") == (
        "2024-01-01",
        "2024-01-01",
    )
    assert _date_bounds("2024-01-02T00:00:00Z", "2024-01-01T00:00:00Z") == (
        "2024-01-02",
        "2024-01-02",
    )
    assert _header_value(None, "x-ratelimit-remaining") is None
    assert _header_value({"xRatelimitRemaining": 5}, "x-ratelimit-remaining") == 5
    assert _header_value({"other": 1}, "x-ratelimit-remaining") is None
    assert _header_value(SimpleNamespace(x_ratelimit_remaining=7), "x-ratelimit-remaining") == 7


def test_adapter_rate_limit_pacing_and_fail_fast(tmp_path) -> None:
    now = [1_700_000_000.0]
    sleeps: list[float] = []

    def advance_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    responses = [
        {"headers": {"xRatelimitRemaining": 0, "xRatelimitReset": 2}, "results": []},
        {
            "headers": {"xRatelimitRemaining": 0, "xRatelimitReset": 1_700_000_005_000},
            "results": [],
        },
        {"headers": {"xRatelimitRemaining": 5, "xRatelimitReset": 60}, "results": []},
        {"headers": {"xRatelimitRemaining": "bad", "xRatelimitReset": "bad"}, "results": []},
        {"headers": {"xRatelimitRemaining": 0, "xRatelimitReset": 0}, "results": []},
        {"headers": {"xRatelimitRemaining": 0, "xRatelimitReset": 30}, "results": []},
    ]
    call_index = 0

    def fake_get(location_id: int) -> dict[str, Any]:
        nonlocal call_index
        value = responses[call_index]
        call_index += 1
        return value

    sdk = SimpleNamespace(locations=SimpleNamespace(get=fake_get), close=lambda: None)
    adapter = OpenAQAdapter(
        ResponseCache(tmp_path / "rate.sqlite3"),
        client=sdk,  # type: ignore[arg-type]
        max_wait_seconds=5.0,
        clock=lambda: now[0],
        sleep=advance_sleep,
    )

    adapter.get_location(1)
    adapter.get_location(2)
    adapter.get_location(3)
    adapter.get_location(4)
    adapter.get_location(5)
    adapter.get_location(6)
    assert sleeps == [2.0, 3.0]

    with pytest.raises(PolicyError) as exhausted:
        adapter.get_location(7)
    assert exhausted.value.code == "RATE_LIMIT_EXCEEDED"
    assert exhausted.value.retryable is True
    assert exhausted.value.retry_after_seconds == 30.0
    assert exhausted.value.as_dict()["retry_after_seconds"] == 30.0


def test_adapter_local_minute_and_hour_windows(tmp_path) -> None:
    now = [100.0]
    sleeps: list[float] = []

    def advance_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    sdk = SimpleNamespace(
        locations=SimpleNamespace(get=lambda location_id: {"results": [{"id": location_id}]}),
        close=lambda: None,
    )
    adapter = OpenAQAdapter(
        ResponseCache(tmp_path / "windows.sqlite3"),
        client=sdk,  # type: ignore[arg-type]
        calls_per_minute=1,
        calls_per_hour=2,
        max_wait_seconds=5.0,
        clock=lambda: now[0],
        sleep=advance_sleep,
    )

    adapter.get_location(1)
    # Within minute window -> 60s wait exceeds 5s cap -> fail fast
    with pytest.raises(PolicyError) as minute_cap:
        adapter.get_location(2)
    assert minute_cap.value.code == "RATE_LIMIT_EXCEEDED"

    # Advance 58s -> 2s wait allowed -> sleeps and succeeds
    now[0] += 58.0
    adapter.get_location(2)
    assert sleeps == [2.0]

    # Advance past minute window; hour window (2/hr) is now exhausted
    now[0] += 61.0
    with pytest.raises(PolicyError) as hour_cap:
        adapter.get_location(3)
    assert hour_cap.value.code == "RATE_LIMIT_EXCEEDED"

    # Advance to 2s before hour window ends -> short wait succeeds and resets hour window
    now[0] = 100.0 + 3_598.0
    adapter.get_location(3)
    assert sleeps == [2.0, 2.0]

    # Advance past hour window -> resets and succeeds without sleeping
    now[0] += 3_601.0
    adapter.get_location(4)


def test_adapter_retries_transient_5xx_and_handles_retry_after_variants(tmp_path) -> None:
    now = [1_700_000_000.0]
    sleeps: list[float] = []

    def advance_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    attempts = [
        FakeHTTPError(503),
        FakeHTTPError(429, {"Retry-After": "1"}),
        FakeHTTPError(429, {"Retry-After": "Tue, 14 Nov 2023 22:13:22 GMT"}),
        {"results": [{"id": 1}]},
    ]

    def flaky_get(location_id: int) -> dict[str, Any]:
        outcome = attempts.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    sdk = SimpleNamespace(locations=SimpleNamespace(get=flaky_get), close=lambda: None)
    adapter = OpenAQAdapter(
        ResponseCache(tmp_path / "retry.sqlite3"),
        client=sdk,  # type: ignore[arg-type]
        max_wait_seconds=5.0,
        max_retries=3,
        clock=lambda: now[0],
        sleep=advance_sleep,
    )
    payload, hit = adapter.get_location(1)
    assert not hit
    assert payload["results"][0]["id"] == 1
    assert sleeps[0] == 0.5
    assert sleeps[1] == 1.0

    # 429 with invalid Retry-After and server reset=0 -> conservative 60s -> fail fast
    bad_date_sdk = SimpleNamespace(
        locations=SimpleNamespace(
            get=lambda _: (_ for _ in ()).throw(FakeHTTPError(429, {"Retry-After": "not-a-date"}))
        ),
        close=lambda: None,
    )
    adapter2 = OpenAQAdapter(
        ResponseCache(tmp_path / "retry2.sqlite3"),
        client=bad_date_sdk,  # type: ignore[arg-type]
        max_wait_seconds=5.0,
        clock=lambda: now[0],
        sleep=advance_sleep,
    )
    with pytest.raises(PolicyError) as err429:
        adapter2.get_location(1)
    assert err429.value.code == "RATE_LIMIT_EXCEEDED"
    assert err429.value.retry_after_seconds == 60.0

    # RateLimitError with max_retries=0 -> converts to structured PolicyError
    rl_sdk = SimpleNamespace(
        locations=SimpleNamespace(
            get=lambda _: (_ for _ in ()).throw(FakeRateLimitError("sdk rate limit"))
        ),
        close=lambda: None,
    )
    adapter3 = OpenAQAdapter(
        ResponseCache(tmp_path / "retry3.sqlite3"),
        client=rl_sdk,  # type: ignore[arg-type]
        max_retries=0,
        clock=lambda: now[0],
    )
    with pytest.raises(PolicyError) as err_rl:
        adapter3.get_location(1)
    assert err_rl.value.code == "RATE_LIMIT_EXCEEDED"

    # Rate limit using captured x-ratelimit-reset from exception headers
    reset_sdk = SimpleNamespace(
        locations=SimpleNamespace(
            get=lambda _: (_ for _ in ()).throw(
                FakeHTTPError(429, {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "20"})
            )
        ),
        close=lambda: None,
    )
    adapter4 = OpenAQAdapter(
        ResponseCache(tmp_path / "retry4.sqlite3"),
        client=reset_sdk,  # type: ignore[arg-type]
        max_wait_seconds=5.0,
        clock=lambda: now[0],
    )
    with pytest.raises(PolicyError) as err_reset:
        adapter4.get_location(1)
    assert err_reset.value.retry_after_seconds == 20.0

    # Non-retryable 404 propagates directly without sleeping
    nf_sdk = SimpleNamespace(
        locations=SimpleNamespace(get=lambda _: (_ for _ in ()).throw(FakeHTTPError(404))),
        close=lambda: None,
    )
    adapter5 = OpenAQAdapter(
        ResponseCache(tmp_path / "retry5.sqlite3"),
        client=nf_sdk,  # type: ignore[arg-type]
        clock=lambda: now[0],
    )
    with pytest.raises(FakeHTTPError):
        adapter5.get_location(1)

    # Exhausted 5xx retries propagate the upstream error
    s503_sdk = SimpleNamespace(
        locations=SimpleNamespace(get=lambda _: (_ for _ in ()).throw(FakeHTTPError(503))),
        close=lambda: None,
    )
    adapter6 = OpenAQAdapter(
        ResponseCache(tmp_path / "retry6.sqlite3"),
        client=s503_sdk,  # type: ignore[arg-type]
        max_retries=1,
        clock=lambda: now[0],
        sleep=advance_sleep,
    )
    with pytest.raises(FakeHTTPError):
        adapter6.get_location(1)

    # Empty or None headers without rate-limit keys are ignored cleanly
    adapter6._capture_rate_limit_headers({"headers": {}})
    adapter6._capture_rate_limit_headers({"headers": None})
