from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from openaq_mcp.archive import ArchiveObject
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


def test_plan_skips_non_overlapping_locations_and_samples_completed_csv(tmp_path: Path) -> None:
    class MixedAPI(FakeAPI):
        def get_location(self, location_id: int):
            payload, hit = super().get_location(location_id)
            loc = payload["results"][0]
            loc["sensors"][0]["parameter"]["name"] = "pm25"
            if location_id == 2:
                loc["datetimeFirst"] = {"utc": "2018-01-01T00:00:00Z"}
                loc["datetimeLast"] = {"utc": "2019-12-31T00:00:00Z"}
            elif location_id == 3:
                loc["datetimeFirst"] = {"utc": "2025-01-01T00:00:00Z"}
                loc["datetimeLast"] = {"utc": "2025-12-31T00:00:00Z"}
            else:
                loc["datetimeFirst"] = {"utc": "2020-01-01T00:00:00Z"}
                loc["datetimeLast"] = {"utc": "2026-01-01T00:00:00Z"}
            return payload, hit

        def get_measurements(self, **arguments: Any):
            self.measurement_calls.append(arguments)
            return (
                {
                    "meta": {"found": 2},
                    "results": [
                        {
                            "period": {"datetimeFrom": {"utc": "2024-01-01T00:00:00Z"}},
                            "value": 10.0,
                            "parameter": {"name": "pm25", "units": "µg/m³"},
                        },
                        {
                            "period": {"datetimeFrom": "2024-01-01T01:00:00Z"},
                            "value": 20.0,
                            "parameter": {"name": "pm25", "units": "µg/m³"},
                        },
                    ],
                },
                False,
            )

    jobs = QueryJobs(MixedAPI(), FakeArchive(), ResultStore(tmp_path))  # type: ignore[arg-type]
    planned = jobs.plan_query(
        location_ids=[1, 2, 3],
        parameter_id=2,
        datetime_from="2024-01-01T00:00:00Z",
        datetime_to="2024-01-02T00:00:00Z",
        resolution="hour",
    )
    assert planned["data"]["estimate"]["locations_with_data"] == 1
    assert planned["data"]["estimate"]["locations_skipped"] == 2
    assert len(planned["data"]["skipped_locations"]) == 2
    assert any("Skipped 2 location(s)" in w for w in planned["warnings"])

    completed = jobs.run_query(plan_id=planned["data"]["plan_id"])
    summary = completed["data"]["output"]["summary"]
    assert summary["value_count"] == 2
    assert summary["value_min"] == 10.0
    assert summary["value_max"] == 20.0
    assert summary["value_mean"] == 15.0
    assert summary["sources"] == ["openaq-api"]

    preview = jobs.inspect_result(result_id=planned["data"]["plan_id"], sample_limit=1)
    assert len(preview["data"]["sample_rows"]) == 1
    assert preview["data"]["sample_rows"][0]["parameter"] == "pm25"
    assert preview["data"]["sample_rows"][0]["units"] == "µg/m³"
    assert preview["data"]["sample_truncated"] is True

    full_preview = jobs.inspect_result(result_id=planned["data"]["plan_id"], sample_limit=5)
    assert len(full_preview["data"]["sample_rows"]) == 2
    assert full_preview["data"]["sample_truncated"] is False

    with pytest.raises(PolicyError) as bad_sample:
        jobs.inspect_result(result_id=planned["data"]["plan_id"], sample_limit=201)
    assert bad_sample.value.code == "SAMPLE_LIMIT_EXCEEDED"


def test_run_query_recovers_missing_daily_history_from_s3_and_handles_caps(tmp_path: Path) -> None:
    class EmptyDailyAPI(FakeAPI):
        def get_location(self, location_id: int):
            payload, hit = super().get_location(location_id)
            payload["results"][0]["sensors"][0]["parameter"]["name"] = "pm25"
            return payload, hit

        def get_measurements(self, **arguments: Any):
            return {"meta": {"found": 0}, "results": []}, False

    class DailyArchive:
        def __init__(self, *, fail: bool = False, empty: bool = False) -> None:
            self.fail = fail
            self.empty = empty
            self.last_matched_by_parameter = True

        def manifest(self, **kwargs: Any):
            if self.fail:
                raise PolicyError("ARCHIVE_BYTE_LIMIT_EXCEEDED", "too big", "bytes <= cap")
            return [] if self.empty else [ArchiveObject("location-1-20200101.csv.gz", 10)]

        def measurements_for_sensors(
            self, *, emit: Any, parameter_name: str | None = None, **kwargs: Any
        ):
            emit(
                {
                    "locationId": 1,
                    "sensorsId": 999,
                    "datetime": "2020-01-01T00:00:00Z",
                    "value": 5.0,
                    "parameter": parameter_name or "pm25",
                    "units": "µg/m³",
                }
            )
            return 10, 1, 1

        def daily_means(self, **kwargs: Any):
            return (
                [
                    {
                        "locationId": 1,
                        "sensorsId": 999,
                        "datetime": "2020-01-01T12:00:00Z",
                        "value": 11.0,
                        "parameter": "pm25",
                        "units": "µg/m³",
                    }
                ],
                15,
                1,
            )

    jobs = QueryJobs(EmptyDailyAPI(), DailyArchive(), ResultStore(tmp_path / "ok"))  # type: ignore[arg-type]
    plan = jobs.plan_query(
        location_ids=[1],
        parameter_id=2,
        datetime_from="2020-01-01T00:00:00Z",
        datetime_to="2020-01-03T00:00:00Z",
        resolution="day",
    )
    done = jobs.run_query(plan_id=plan["data"]["plan_id"])
    assert done["data"]["output"]["rows"] == 1
    assert done["usage"]["archive_objects"] == 1
    assert any("Recovered 1 missing historical daily" in w for w in done["warnings"])
    assert any("matched by pollutant name" in w for w in done["warnings"])

    raw_plan = jobs.plan_query(
        location_ids=[1],
        parameter_id=2,
        datetime_from="2020-01-01T00:00:00Z",
        datetime_to="2020-03-01T00:00:00Z",
        resolution="raw",
    )
    raw_done = jobs.run_query(plan_id=raw_plan["data"]["plan_id"])
    assert any("matched by pollutant name" in w for w in raw_done["warnings"])

    capped = QueryJobs(EmptyDailyAPI(), DailyArchive(fail=True), ResultStore(tmp_path / "cap"))  # type: ignore[arg-type]
    cap_plan = capped.plan_query(
        location_ids=[1],
        parameter_id=2,
        datetime_from="2020-01-01T00:00:00Z",
        datetime_to="2020-01-03T00:00:00Z",
        resolution="day",
    )
    cap_done = capped.run_query(plan_id=cap_plan["data"]["plan_id"])
    assert any("Skipped S3 daily recovery" in w for w in cap_done["warnings"])

    empty_m = QueryJobs(EmptyDailyAPI(), DailyArchive(empty=True), ResultStore(tmp_path / "empty"))  # type: ignore[arg-type]
    empty_plan = empty_m.plan_query(
        location_ids=[1],
        parameter_id=2,
        datetime_from="2020-01-01T00:00:00Z",
        datetime_to="2020-01-03T00:00:00Z",
        resolution="day",
    )
    empty_done = empty_m.run_query(plan_id=empty_plan["data"]["plan_id"])
    assert empty_done["data"]["output"]["rows"] == 0

    # Defensive early-return paths for _parse_utc, missing CSV sample, and daily recovery guards
    import threading
    from datetime import UTC, date, datetime

    from openaq_mcp.jobs import _JobCancelled, _parse_utc

    assert _parse_utc("not-a-timestamp") is None
    assert ResultStore(tmp_path / "nocsv").sample_rows("a" * 32, 5) == ([], False)

    now = datetime(2026, 5, 1, tzinfo=UTC)
    warnings: list[str] = []
    no_cancel = threading.Event()
    # Missing timezone/parameter_name
    jobs._recover_daily_archive(
        target={"location_id": 1, "timezone": None, "parameter_name": None, "sensor_ids": [10]},
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 1, 3, tzinfo=UTC),
        observed_dates=set(),
        usage={"api_requests": 0, "archive_objects": 0, "bytes": 0},
        archive_budget=100,
        emit=lambda row, src: None,
        warnings=warnings,
        cancel_event=no_cancel,
        now=now,
    )
    # Recent window inside archive freshness buffer
    jobs._recover_daily_archive(
        target={"location_id": 1, "timezone": "UTC", "parameter_name": "pm25", "sensor_ids": [10]},
        start=datetime(2026, 4, 28, tzinfo=UTC),
        end=datetime(2026, 4, 30, tzinfo=UTC),
        observed_dates=set(),
        usage={"api_requests": 0, "archive_objects": 0, "bytes": 0},
        archive_budget=100,
        emit=lambda row, src: None,
        warnings=warnings,
        cancel_event=no_cancel,
        now=now,
    )
    # All expected dates already observed
    jobs._recover_daily_archive(
        target={"location_id": 1, "timezone": "UTC", "parameter_name": "pm25", "sensor_ids": [10]},
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 1, 2, tzinfo=UTC),
        observed_dates={date(2020, 1, 1)},
        usage={"api_requests": 0, "archive_objects": 0, "bytes": 0},
        archive_budget=100,
        emit=lambda row, src: None,
        warnings=warnings,
        cancel_event=no_cancel,
        now=now,
    )
    # Exhausted archive byte budget
    jobs._recover_daily_archive(
        target={"location_id": 1, "timezone": "UTC", "parameter_name": "pm25", "sensor_ids": [10]},
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 1, 3, tzinfo=UTC),
        observed_dates=set(),
        usage={"api_requests": 0, "archive_objects": 0, "bytes": 100},
        archive_budget=100,
        emit=lambda row, src: None,
        warnings=warnings,
        cancel_event=no_cancel,
        now=now,
    )
    assert warnings == []

    # Daily recovery respects cancellation
    cancelled = threading.Event()
    cancelled.set()
    with pytest.raises(_JobCancelled):
        jobs._recover_daily_archive(
            target={
                "location_id": 1,
                "timezone": "UTC",
                "parameter_name": "pm25",
                "sensor_ids": [10],
            },
            start=datetime(2020, 1, 1, tzinfo=UTC),
            end=datetime(2020, 1, 3, tzinfo=UTC),
            observed_dates=set(),
            usage={"api_requests": 0, "archive_objects": 0, "bytes": 0},
            archive_budget=100,
            emit=lambda row, src: None,
            warnings=warnings,
            cancel_event=cancelled,
            now=now,
        )


def test_resumable_chunked_s3_job_resumes_completed_chunks_after_failure(tmp_path: Path) -> None:
    class ResumableArchive:
        def __init__(self) -> None:
            self.calls: list[list[str]] = []
            self.fail_second_chunk = True
            self.last_matched_by_parameter = False

        def manifest(self, **kwargs: Any) -> list[ArchiveObject]:
            return [
                ArchiveObject("location-1-20200101.csv.gz", 10),
                ArchiveObject("location-1-20200102.csv.gz", 10),
                ArchiveObject("location-1-20200103.csv.gz", 10),
            ]

        def measurements_for_sensors(
            self,
            *,
            manifest: list[ArchiveObject],
            emit: Any,
            **kwargs: Any,
        ) -> tuple[int, int, int]:
            keys = [item.key for item in manifest]
            self.calls.append(keys)
            if self.fail_second_chunk and "location-1-20200103.csv.gz" in keys:
                raise RuntimeError("transient s3 outage")
            for idx, item in enumerate(manifest, start=1):
                emit(
                    {
                        "locationId": 1,
                        "sensorsId": 100,
                        "datetime": f"2020-01-0{idx}T00:00:00Z",
                        "value": "bad" if item.key.endswith("02.csv.gz") else 10.0 * idx,
                        "parameter": "pm25",
                        "units": "µg/m³",
                    }
                )
            return sum(item.size for item in manifest), len(manifest), len(manifest)

    archive = ResumableArchive()
    store = ResultStore(tmp_path / "resume")
    jobs = QueryJobs(FakeAPI(), archive, store, archive_chunk_size=2)  # type: ignore[arg-type]
    try:
        plan = jobs.plan_query(
            location_ids=[1],
            parameter_id=2,
            datetime_from="2020-01-01T00:00:00Z",
            datetime_to="2020-03-01T00:00:00Z",
            resolution="raw",
        )
        plan_id = plan["data"]["plan_id"]

        with pytest.raises(RuntimeError, match="transient s3 outage"):
            jobs.run_query(plan_id=plan_id)

        failed = jobs.inspect_result(result_id=plan_id)["data"]
        assert failed["status"] == "failed"
        assert failed["resumable"] is True
        assert store.chunk_dir(plan_id).exists()
        assert len(archive.calls) == 2

        # Fingerprint mismatch returns None cleanly
        assert store.read_chunk(plan_id, "t0-s0-c0", "wrong-fingerprint") is None
        with pytest.raises(PolicyError) as bad_chunk:
            store.read_chunk(plan_id, "../bad", "fp")
        assert bad_chunk.value.code == "INVALID_CHUNK_ID"

        # Resume: chunk 1 comes from disk checkpoint (0 S3 downloads), only chunk 2 downloads
        archive.calls.clear()
        archive.fail_second_chunk = False
        done = jobs.run_query(plan_id=plan_id)
        assert done["data"]["status"] == "complete"
        assert done["data"]["output"]["rows"] == 3
        assert done["data"]["usage"]["archive_chunks_resumed"] == 1
        assert done["data"]["usage"]["archive_chunks_downloaded"] == 1
        assert archive.calls == [["location-1-20200103.csv.gz"]]
        assert not store.chunk_dir(plan_id).exists()
        assert any("Resumed 1 completed archive chunk" in w for w in done["warnings"])
    finally:
        jobs.close()


def test_background_jobs_polling_cancellation_and_error_states(tmp_path: Path) -> None:
    import threading
    import time

    started = threading.Event()
    proceed = threading.Event()

    class GatedArchive:
        def __init__(self) -> None:
            self.last_matched_by_parameter = False
            self.fail_mode: str | None = None

        def manifest(self, **kwargs: Any) -> list[ArchiveObject]:
            return [
                ArchiveObject("location-1-20200101.csv.gz", 10),
                ArchiveObject("location-1-20200102.csv.gz", 10),
            ]

        def measurements_for_sensors(
            self, *, manifest: list[ArchiveObject], emit: Any, **kwargs: Any
        ) -> tuple[int, int, int]:
            started.set()
            proceed.wait(timeout=5)
            if self.fail_mode == "policy":
                raise PolicyError("ARCHIVE_OBJECT_TOO_LARGE", "too large", "size <= cap")
            if self.fail_mode == "runtime":
                raise RuntimeError("s3 reset")
            emit(
                {
                    "locationId": 1,
                    "sensorsId": 100,
                    "datetime": "2020-01-01T00:00:00Z",
                    "value": 8.0,
                    "parameter": "pm25",
                    "units": "µg/m³",
                }
            )
            return 10, 1, 1

    archive = GatedArchive()
    store = ResultStore(tmp_path / "bg")
    jobs = QueryJobs(FakeAPI(), archive, store, archive_chunk_size=1)  # type: ignore[arg-type]

    def wait_until_not_running(pid: str) -> dict[str, Any]:
        for _ in range(200):
            data = jobs.inspect_result(result_id=pid)["data"]
            if data["status"] != "running":
                return data
            time.sleep(0.01)
        raise AssertionError("background job did not finish in time")

    try:
        # 1. Start in background, confirm idempotent background call, block sync call, then cancel
        plan1 = jobs.plan_query(
            location_ids=[1],
            parameter_id=2,
            datetime_from="2020-01-01T00:00:00Z",
            datetime_to="2020-03-01T00:00:00Z",
            resolution="raw",
        )
        pid1 = plan1["data"]["plan_id"]
        running = jobs.run_query(plan_id=pid1, background=True)
        assert running["data"]["status"] == "running"
        assert started.wait(timeout=5)

        # Idempotent background call while running
        still_running = jobs.run_query(plan_id=pid1, background=True)
        assert still_running["data"]["status"] == "running"

        # Synchronous run_query rejected while running
        with pytest.raises(PolicyError) as busy:
            jobs.run_query(plan_id=pid1, background=False)
        assert busy.value.code == "PLAN_STATE_INVALID"

        # Cancel while chunk 1 is running -> completes chunk 1, cancels before chunk 2
        cancel_resp = jobs.cancel_query(plan_id=pid1)
        assert cancel_resp["data"]["cancellation_requested"] is True
        proceed.set()
        cancelled = wait_until_not_running(pid1)
        assert cancelled["status"] == "cancelled"
        assert cancelled["resumable"] is True
        assert store.chunk_dir(pid1).exists()

        # Resume in background -> completes using checkpointed chunk 1
        resumed = jobs.run_query(plan_id=pid1, background=True)
        assert resumed["data"]["status"] == "running"
        finished = wait_until_not_running(pid1)
        assert finished["status"] == "complete"
        assert finished["usage"]["archive_chunks_resumed"] == 1

        # Cancelling a completed plan is a safe no-op with warning
        no_cancel = jobs.cancel_query(plan_id=pid1)
        assert no_cancel["data"]["status"] == "complete"
        assert any("already complete" in w for w in no_cancel["warnings"])

        # 2. Cancelling a planned (not-yet-running) plan marks it cancelled immediately
        plan2 = jobs.plan_query(
            location_ids=[1],
            parameter_id=2,
            datetime_from="2020-01-01T00:00:00Z",
            datetime_to="2020-03-01T00:00:00Z",
            resolution="raw",
        )
        pid2 = plan2["data"]["plan_id"]
        assert jobs.cancel_query(plan_id=pid2)["data"]["status"] == "cancelled"

        # 3. Background PolicyError transitions to failed (non-resumable) with structured error
        archive.fail_mode = "policy"
        jobs.run_query(plan_id=pid2, background=True)
        policy_failed = wait_until_not_running(pid2)
        assert policy_failed["status"] == "failed"
        assert policy_failed["resumable"] is False
        assert policy_failed["error"]["code"] == "ARCHIVE_OBJECT_TOO_LARGE"

        # 4. Background runtime error transitions to failed (resumable)
        archive.fail_mode = "runtime"
        jobs.run_query(plan_id=pid2, background=True)
        rt_failed = wait_until_not_running(pid2)
        assert rt_failed["status"] == "failed"
        assert rt_failed["resumable"] is True

        # 5. Unknown plan status rejected cleanly
        bad_meta = {**store.read_metadata(pid2), "status": "weird"}
        store.write_metadata(pid2, bad_meta)
        with pytest.raises(PolicyError) as bad_state:
            jobs.run_query(plan_id=pid2)
        assert bad_state.value.code == "PLAN_STATE_INVALID"

        # 6. API pagination cancellation check + close() signalling active background job
        api_plan = jobs.plan_query(
            location_ids=[1],
            parameter_id=2,
            datetime_from="2024-01-01T00:00:00Z",
            datetime_to="2024-01-02T00:00:00Z",
            resolution="hour",
        )
        cancel_now = threading.Event()
        cancel_now.set()
        api_cancelled = jobs._execute_plan(
            api_plan["data"], cancel_event=cancel_now, persist_progress=False
        )
        assert api_cancelled["status"] == "cancelled"

        # Test close() cancels active event cleanly
        archive.fail_mode = None
        started.clear()
        proceed.clear()
        plan3 = jobs.plan_query(
            location_ids=[1],
            parameter_id=2,
            datetime_from="2020-01-01T00:00:00Z",
            datetime_to="2020-03-01T00:00:00Z",
            resolution="raw",
        )
        jobs.run_query(plan_id=plan3["data"]["plan_id"], background=True)
        assert started.wait(timeout=5)
        proceed.set()
    finally:
        jobs.close()
