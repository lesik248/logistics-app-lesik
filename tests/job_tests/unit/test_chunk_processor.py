"""Unit-тесты ChunkProcessor: обработка строк, ошибки валидации и финализация порции."""

from datetime import datetime, timezone

import pytest

from logistics_app_lesik.domain.job_models import (
    PROCESSING_FAILED_CODE,
    VALIDATION_ERROR_CODE,
    ChunkMessage,
    RawJobRow,
)
from logistics_app_lesik.jobs.app.processor import ChunkProcessor

VALID_ROW = dict(
    trip_id="T-1",
    route_id="WAW-POZ",
    distance_km="310",
    base_duration_min="195",
    departure_at="2026-12-28T08:00:00+01:00",
    vehicle_type="truck",
)


def make_row(row_number: int, **overrides) -> RawJobRow:
    values = {**VALID_ROW, **overrides}
    return RawJobRow(row_number=row_number, **values)


def make_chunk(rows, job_id="job-1", chunk_index=0) -> ChunkMessage:
    return ChunkMessage(job_id=job_id, chunk_index=chunk_index, rows=rows)


class FakeJobsRepository:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def mark_running(self, job_id: str) -> None:
        self.calls.append(f"mark_running:{job_id}")

    async def recompute_status(self, job_id: str) -> None:
        self.calls.append(f"recompute_status:{job_id}")


class FakeResultsRepository:
    def __init__(self) -> None:
        self.saved: list = []

    async def save_outcomes(self, outcomes) -> None:
        self.saved.append(list(outcomes))


class StubForecastService:
    """Прогноз-двойник: duration = base + 10; умеет падать по заданию."""

    def __init__(self) -> None:
        self.calls = 0

    async def predict(self, payload):
        self.calls += 1
        from logistics_app_lesik.domain.models import ForecastResult

        # Повторяет ключевую часть ForecastService._validate: naive datetime
        # и пустой маршрут — ошибка валидации строки.
        if payload.departure_at.tzinfo is None or payload.departure_at.utcoffset() is None:
            raise ValueError("departure_at must be timezone-aware")
        if not payload.route_id.strip():
            raise ValueError("route_id must not be empty")

        duration = payload.base_duration_min + 10
        return ForecastResult(
            duration_min=duration,
            arrival_at=payload.departure_at.replace(tzinfo=timezone.utc),
            provider="external",
            model_version="external-v1",
        )


class ExplodingForecastService:
    async def predict(self, payload):
        raise RuntimeError("forecast backend down")


def make_processor(jobs_repo=None, results_repo=None, forecast=None) -> ChunkProcessor:
    return ChunkProcessor(
        jobs_repository=jobs_repo or FakeJobsRepository(),
        results_repository=results_repo or FakeResultsRepository(),
        forecast_service=forecast or StubForecastService(),
    )


class TestProcess:
    @pytest.mark.asyncio
    async def test_valid_rows_produce_success_outcomes(self):
        results_repo = FakeResultsRepository()
        processor = make_processor(results_repo=results_repo)
        chunk = make_chunk([make_row(1), make_row(2, trip_id="T-2")])

        await processor.process(chunk)

        outcomes = results_repo.saved[0]
        assert len(outcomes) == 2
        assert all(outcome.is_ok for outcome in outcomes)
        assert outcomes[0].duration_min == 205
        assert outcomes[0].provider == "external"
        assert outcomes[0].model_version == "external-v1"

    @pytest.mark.asyncio
    async def test_invalid_rows_marked_error_and_valid_rows_still_processed(self):
        # Частично неправильный CSV: ошибочные строки не прерывают порцию.
        results_repo = FakeResultsRepository()
        processor = make_processor(results_repo=results_repo)
        chunk = make_chunk(
            [
                make_row(1),
                make_row(2, distance_km="abc"),          # не-числовая дистанция
                make_row(3, departure_at="2026-12-28T08:00:00"),  # naive datetime
                make_row(4, vehicle_type="spaceship"),    # неизвестный транспорт
                make_row(5, trip_id="T-5"),
            ]
        )

        await processor.process(chunk)

        outcomes = results_repo.saved[0]
        ok_numbers = [o.row_number for o in outcomes if o.is_ok]
        failed_numbers = [o.row_number for o in outcomes if not o.is_ok]
        assert ok_numbers == [1, 5]
        assert failed_numbers == [2, 3, 4]
        assert {o.error_code for o in outcomes if not o.is_ok} == {VALIDATION_ERROR_CODE}
        assert all(o.error_reason for o in outcomes if not o.is_ok)

    @pytest.mark.asyncio
    async def test_all_rows_invalid_still_saves_outcomes(self):
        results_repo = FakeResultsRepository()
        processor = make_processor(results_repo=results_repo)
        chunk = make_chunk([make_row(1, distance_km="x"), make_row(2, distance_km="y")])

        await processor.process(chunk)

        outcomes = results_repo.saved[0]
        assert len(outcomes) == 2
        assert all(not outcome.is_ok for outcome in outcomes)

    @pytest.mark.asyncio
    async def test_unexpected_error_propagates_for_retry(self):
        # Внешний сбой прогнозирования — не ошибка строки: исключение
        # уходит наверх, чтобы воркер повторил порцию.
        processor = make_processor(forecast=ExplodingForecastService())
        chunk = make_chunk([make_row(1)])

        with pytest.raises(RuntimeError, match="forecast backend down"):
            await processor.process(chunk)

    @pytest.mark.asyncio
    async def test_process_calls_repository_in_expected_order(self):
        jobs_repo = FakeJobsRepository()
        results_repo = FakeResultsRepository()
        processor = make_processor(jobs_repo=jobs_repo, results_repo=results_repo)

        await processor.process(make_chunk([make_row(1)]))

        # Статус RUNNING до расчётов; пересчёт статуса — после сохранения итогов.
        assert jobs_repo.calls == ["mark_running:job-1", "recompute_status:job-1"]
        assert len(results_repo.saved) == 1

    @pytest.mark.asyncio
    async def test_forecast_called_once_per_row(self):
        forecast = StubForecastService()
        processor = make_processor(forecast=forecast)

        await processor.process(make_chunk([make_row(1), make_row(2), make_row(3)]))

        assert forecast.calls == 3


class TestFailChunk:
    @pytest.mark.asyncio
    async def test_fail_chunk_saves_processing_failed_for_all_rows(self):
        results_repo = FakeResultsRepository()
        processor = make_processor(results_repo=results_repo)
        chunk = make_chunk([make_row(1), make_row(2)])

        await processor.fail_chunk(chunk, reason="retries exhausted: broker timeout")

        outcomes = results_repo.saved[0]
        assert len(outcomes) == 2
        assert all(not outcome.is_ok for outcome in outcomes)
        assert {o.error_code for o in outcomes} == {PROCESSING_FAILED_CODE}
        assert all("broker timeout" in (o.error_reason or "") for o in outcomes)

    @pytest.mark.asyncio
    async def test_fail_chunk_recomputes_status(self):
        jobs_repo = FakeJobsRepository()
        processor = make_processor(jobs_repo=jobs_repo)

        await processor.fail_chunk(make_chunk([make_row(1)]), reason="boom")

        assert jobs_repo.calls == ["recompute_status:job-1"]

    @pytest.mark.asyncio
    async def test_fail_chunk_clips_long_reason(self):
        results_repo = FakeResultsRepository()
        processor = make_processor(results_repo=results_repo)

        await processor.fail_chunk(make_chunk([make_row(1)]), reason="x" * 500)

        assert len(results_repo.saved[0][0].error_reason) == 200
