from datetime import UTC, datetime

import pytest

from openaq_mcp.policy import Backend, PolicyError, plan_measurement_query

NOW = datetime(2026, 9, 22, tzinfo=UTC)


def test_short_raw_query_uses_api() -> None:
    plan = plan_measurement_query(
        datetime_from="2026-01-01T00:00:00Z",
        datetime_to="2026-01-15T00:00:00Z",
        resolution="raw",
        max_results=100,
        now=NOW,
    )
    assert plan.backend is Backend.API


def test_long_historical_raw_query_uses_archive() -> None:
    plan = plan_measurement_query(
        datetime_from="2025-01-01T00:00:00Z",
        datetime_to="2025-03-01T00:00:00Z",
        resolution="raw",
        max_results=100,
        now=NOW,
    )
    assert plan.backend is Backend.ARCHIVE


def test_hourly_query_preserves_api_resolution() -> None:
    plan = plan_measurement_query(
        datetime_from="2020-01-01T00:00:00Z",
        datetime_to="2020-06-01T00:00:00Z",
        resolution="hour",
        max_results=100,
        now=NOW,
    )
    assert plan.backend is Backend.API
    assert plan.resolution.value == "hour"


def test_timezone_is_required() -> None:
    with pytest.raises(PolicyError, match="timezone"):
        plan_measurement_query(
            datetime_from="2025-01-01T00:00:00",
            datetime_to="2025-01-02T00:00:00Z",
            resolution="raw",
            max_results=100,
            now=NOW,
        )


def test_long_recent_raw_query_suggests_a_split() -> None:
    with pytest.raises(PolicyError) as caught:
        plan_measurement_query(
            datetime_from="2026-07-01T00:00:00Z",
            datetime_to="2026-09-20T00:00:00Z",
            resolution="raw",
            max_results=100,
            now=NOW,
        )
    assert caught.value.code == "MIXED_BACKEND_INTERVAL"
    assert len(caught.value.suggestions) == 2

