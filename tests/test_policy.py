from datetime import UTC, datetime

import pytest

from openaq_mcp.policy import (
    Backend,
    PolicyError,
    SummaryGroup,
    plan_bulk_window,
    plan_measurement_query,
    validate_summary_query,
)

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


@pytest.mark.parametrize(
    ("resolution", "start"), [("month", "2021-01-01T00:00:00Z"), ("year", "2010-01-01T00:00:00Z")]
)
def test_coarse_resolutions_use_api(resolution: str, start: str) -> None:
    plan = plan_measurement_query(
        datetime_from=start,
        datetime_to="2025-01-01T00:00:00Z",
        resolution=resolution,
        max_results=100,
        now=NOW,
    )
    assert plan.backend is Backend.API


def test_hourly_query_is_limited_to_one_year() -> None:
    with pytest.raises(PolicyError) as caught:
        plan_measurement_query(
            datetime_from="2020-01-01T00:00:00Z",
            datetime_to="2021-01-02T00:00:00Z",
            resolution="hour",
            max_results=100,
            now=NOW,
        )
    assert caught.value.code == "API_INTERVAL_EXCEEDED"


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


def test_bulk_raw_query_routes_archive_and_recent_api() -> None:
    plan = plan_bulk_window(
        datetime_from="2026-01-01T00:00:00Z",
        datetime_to="2026-09-22T00:00:00Z",
        resolution="raw",
        now=NOW,
    )
    assert [segment.backend for segment in plan.segments] == [Backend.ARCHIVE, Backend.API]
    assert plan.segments[0].end == plan.segments[1].start


def test_bulk_raw_query_is_limited_to_ten_years() -> None:
    with pytest.raises(PolicyError) as caught:
        plan_bulk_window(
            datetime_from="2010-01-01T00:00:00Z",
            datetime_to="2025-01-01T00:00:00Z",
            resolution="raw",
            now=NOW,
        )
    assert caught.value.code == "BULK_INTERVAL_EXCEEDED"


def test_summary_is_bounded_to_one_year() -> None:
    with pytest.raises(PolicyError) as caught:
        validate_summary_query(
            datetime_from="2020-01-01T00:00:00Z",
            datetime_to="2021-01-02T00:00:00Z",
            group_by="hour_of_day",
        )
    assert caught.value.code == "SUMMARY_INTERVAL_EXCEEDED"


def test_summary_group_is_typed() -> None:
    _, _, group = validate_summary_query(
        datetime_from="2020-01-01T00:00:00Z",
        datetime_to="2020-12-31T00:00:00Z",
        group_by="day_of_week",
    )
    assert group is SummaryGroup.DAY_OF_WEEK
