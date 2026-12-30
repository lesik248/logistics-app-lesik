from __future__ import annotations

import logging
from collections.abc import Sequence
from time import perf_counter

from logistics_app_lesik.forecasting.service import ForecastService
from logistics_app_lesik.jobs.interfaces import JobRepository, RowResultsRepository
from logistics_app_lesik.domain.job_models import (
    PROCESSING_FAILED_CODE,
    VALIDATION_ERROR_CODE,
    ChunkMessage,
    RawJobRow,
    RowOutcome,
    clip_reason,
)

logger = logging.getLogger(__name__)


class ChunkProcessor:
    """Обработка порции: прогноз по каждой строке и сохранение итогов.

    Прогнозирование выполняется вне транзакций; запись итогов и пересчёт статуса —
    отдельные независимые транзакции. Прогноз берётся напрямую из первой задачи,
    без HTTP к собственному API и без сессий диспетчера.
    """

    def __init__(
        self,
        *,
        jobs_repository: JobRepository,
        results_repository: RowResultsRepository,
        forecast_service: ForecastService,
    ) -> None:
        self._jobs_repository = jobs_repository
        self._results_repository = results_repository
        self._forecast_service = forecast_service

    async def process(self, message: ChunkMessage) -> None:
        started = perf_counter()
        await self._jobs_repository.mark_running(message.job_id)

        outcomes = [await self._process_row(message.job_id, row) for row in message.rows]
        await self._results_repository.save_outcomes(outcomes)
        await self._jobs_repository.recompute_status(message.job_id)

        logger.info(
            "chunk_processed",
            extra={
                "job_id": message.job_id,
                "chunk_index": message.chunk_index,
                "rows": len(message.rows),
                "succeeded": sum(outcome.is_ok for outcome in outcomes),
                "elapsed_ms": round((perf_counter() - started) * 1000, 2),
            },
        )

    async def fail_chunk(self, message: ChunkMessage, reason: str) -> None:
        """Фиксирует ошибку оставшихся строк порции после исчерпания попыток."""
        await self._save_failures(message, reason)
        await self._jobs_repository.recompute_status(message.job_id)
        logger.error(
            "chunk_failed_final",
            extra={
                "job_id": message.job_id,
                "chunk_index": message.chunk_index,
                "rows": len(message.rows),
                "reason": clip_reason(reason),
            },
        )

    async def _process_row(self, job_id: str, row: RawJobRow) -> RowOutcome:
        try:
            forecast_input = row.to_forecast_input()
            result = await self._forecast_service.predict(forecast_input)
        except ValueError as exc:
            # Некорректная строка — помечаем ошибочной и продолжаем работу.
            return RowOutcome.failure(
                job_id=job_id,
                row=row,
                error_code=VALIDATION_ERROR_CODE,
                error_reason=clip_reason(str(exc)),
            )
        return RowOutcome.success(job_id=job_id, row=row, result=result)

    async def _save_failures(self, message: ChunkMessage, reason: str) -> None:
        failures: Sequence[RowOutcome] = [
            RowOutcome.failure(
                job_id=message.job_id,
                row=row,
                error_code=PROCESSING_FAILED_CODE,
                error_reason=clip_reason(reason),
            )
            for row in message.rows
        ]
        # Уже обработанные строки не затираются: вставка идемпотентна по первичному ключу.
        await self._results_repository.save_outcomes(failures)
