"""Unit-тесты JobsFacade: делегирование, запрет раннего скачивания и CSV результата."""

from datetime import datetime, timezone

import pytest

from logistics_app_lesik.domain.job_exceptions import (
    JobConflictError,
    JobNotFoundError,
)
from logistics_app_lesik.domain.job_models import (
    JobSnapshot,
    JobStatus,
    RawJobRow,
    RowOutcome,
)
from logistics_app_lesik.facades.jobs_facade import RESULT_COLUMNS, JobsFacade, render_result_csv


def make_row(row_number: int) -> RawJobRow:
    return RawJobRow(
        row_number=row_number,
        trip_id=f"T-{row_number}",
        route_id="WAW-POZ",
        distance_km="310",
        base_duration_min="195",
        departure_at="2026-12-28T08:00:00+01:00",
        vehicle_type="truck",
    )


def make_outcome(row_number: int, *, ok: bool) -> RowOutcome:
    if ok:
        return RowOutcome(
            job_id="job-1",
            row_number=row_number,
            trip_id=f"T-{row_number}",
            is_ok=True,
            duration_min=205,
            arrival_at="2026-12-28T11:25:00+00:00",
            provider="external",
            model_version="external-v1",
        )
    return RowOutcome(
        job_id="job-1",
        row_number=row_number,
        trip_id=f"T-{row_number}",
        is_ok=False,
        error_code="VALIDATION_ERROR",
        error_reason="invalid distance_km",
    )


class FakeProducer:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    async def submit(self, *, idempotency_key: str, csv_bytes: bytes):
        self.calls.append({"idempotency_key": idempotency_key, "csv_bytes": csv_bytes})
        return "job-new", JobStatus.QUEUED


class FakeJobsRepository:
    def __init__(self, snapshot: JobSnapshot | None = None) -> None:
        self.snapshot = snapshot

    async def get_snapshot(self, job_id: str) -> JobSnapshot:
        if self.snapshot is None:
            raise JobNotFoundError(job_id)
        return self.snapshot


class FakeResultsRepository:
    def __init__(self, outcomes) -> None:
        self._outcomes = outcomes

    async def save_outcomes(self, outcomes) -> None:
        raise AssertionError("facade must not save outcomes")

    async def ordered_outcomes(self, job_id: str):
        return list(self._outcomes)


def make_facade(
    producer=None,
    snapshot: JobSnapshot | None = None,
    outcomes=None,
) -> tuple[JobsFacade, FakeProducer, FakeJobsRepository]:
    producer = producer or FakeProducer()
    jobs_repository = FakeJobsRepository(snapshot)
    results_repository = FakeResultsRepository(outcomes or [])
    facade = JobsFacade(
        producer=producer,
        jobs_repository=jobs_repository,
        results_repository=results_repository,
    )
    return facade, producer, jobs_repository


def snapshot(status: JobStatus, *, total=3, succeeded=0, failed=0) -> JobSnapshot:
    return JobSnapshot(
        job_id="job-1",
        status=status,
        total_rows=total,
        succeeded_rows=succeeded,
        failed_rows=failed,
    )


class TestSubmit:
    @pytest.mark.asyncio
    async def test_submit_delegates_to_producer(self):
        facade, producer, _ = make_facade()
        csv_bytes = b"trip_id,..."

        job_id, status = await facade.submit_job(
            idempotency_key="key-1", csv_bytes=csv_bytes
        )

        assert job_id == "job-new"
        assert status is JobStatus.QUEUED
        assert producer.calls == [
            {"idempotency_key": "key-1", "csv_bytes": csv_bytes}
        ]


class TestGetJob:
    @pytest.mark.asyncio
    async def test_get_job_returns_snapshot(self):
        facade, _, _ = make_facade(snapshot=snapshot(JobStatus.RUNNING))

        result = await facade.get_job("job-1")

        assert result.status is JobStatus.RUNNING

    @pytest.mark.asyncio
    async def test_get_job_unknown_raises(self):
        facade, _, _ = make_facade(snapshot=None)

        with pytest.raises(JobNotFoundError):
            await facade.get_job("missing")


class TestRenderResultCsv:
    @pytest.mark.parametrize(
        "status",
        [JobStatus.QUEUED, JobStatus.RUNNING],
    )
    @pytest.mark.asyncio
    async def test_result_before_completion_is_forbidden(self, status: JobStatus):
        # Запрет раннего скачивания: не финальный статус — ошибка.
        facade, _, _ = make_facade(snapshot=snapshot(status))

        with pytest.raises(JobConflictError, match="not ready"):
            await facade.render_result_csv("job-1")

    @pytest.mark.parametrize(
        "status",
        [JobStatus.COMPLETED, JobStatus.PARTIAL, JobStatus.FAILED],
    )
    @pytest.mark.asyncio
    async def test_result_available_for_final_statuses(self, status: JobStatus):
        facade, _, _ = make_facade(
            snapshot=snapshot(status, succeeded=2, failed=1),
            outcomes=[make_outcome(1, ok=True), make_outcome(2, ok=False)],
        )

        csv_content = await facade.render_result_csv("job-1")

        assert csv_content.startswith(",".join(RESULT_COLUMNS))
        assert "T-1" in csv_content


def test_render_result_csv_formats_success_and_failure_rows():
    outcomes = [
        make_outcome(1, ok=True),
        make_outcome(2, ok=False),
    ]

    csv_content = render_result_csv(outcomes)

    lines = csv_content.strip().splitlines()
    assert lines[0] == (
        "trip_id,duration_min,arrival_at,provider,model_version,error_code,error_reason"
    )
    # Успешная строка: расчёт заполнен, поля ошибок пустые.
    assert lines[1] == "T-1,205,2026-12-28T11:25:00+00:00,external,external-v1,,"
    # Ошибочная строка: расчёт пуст, ошибка заполнена.
    assert lines[2] == "T-2,,,,,VALIDATION_ERROR,invalid distance_km"


def test_render_result_csv_empty_when_no_outcomes():
    assert render_result_csv([]).strip() == (
        "trip_id,duration_min,arrival_at,provider,model_version,error_code,error_reason"
    )


def test_render_result_csv_escapes_commas_in_reason():
    outcome = RowOutcome.failure(
        job_id="job-1",
        row=make_row(1),
        error_code="PROCESSING_FAILED",
        error_reason='boom, "quoted"',
    )

    csv_content = render_result_csv([outcome])

    assert '"boom, ""quoted"""' in csv_content
