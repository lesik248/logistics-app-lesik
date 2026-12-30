from __future__ import annotations

from asyncio import Protocol
import csv
import io
from collections.abc import Sequence

from logistics_app_lesik.jobs.exceptions import JobConflictError
from logistics_app_lesik.jobs.factory import JobRepository, RowResultsRepository
from logistics_app_lesik.jobs.models import ChunkMessage, ExistingJob, JobSnapshot, JobStatus, RawJobRow, RowOutcome
from logistics_app_lesik.jobs.producer import JobProducer


RESULT_COLUMNS: tuple[str, ...] = (
    "trip_id",
    "duration_min",
    "arrival_at",
    "provider",
    "model_version",
    "error_code",
    "error_reason",
)


class JobsFacade:
    def __init__(
        self,
        *,
        producer: JobProducer,
        jobs_repository: JobRepository,
        results_repository: RowResultsRepository,
    ) -> None:
        self._producer = producer
        self._jobs_repository = jobs_repository
        self._results_repository = results_repository

    async def submit_job(
        self, *, idempotency_key: str, csv_bytes: bytes
    ) -> tuple[str, JobStatus]:
        return await self._producer.submit(
            idempotency_key=idempotency_key, csv_bytes=csv_bytes
        )

    async def get_job(self, job_id: str) -> JobSnapshot:
        return await self._jobs_repository.get_snapshot(job_id)

    async def render_result_csv(self, job_id: str) -> str:
        snapshot = await self._jobs_repository.get_snapshot(job_id)
        if not snapshot.is_final:
            raise JobConflictError("job result is not ready yet")
        outcomes = await self._results_repository.ordered_outcomes(job_id)
        return render_result_csv(outcomes)


def render_result_csv(outcomes: Sequence[RowOutcome]) -> str:
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(RESULT_COLUMNS)
    for outcome in outcomes:
        writer.writerow(
            [
                outcome.trip_id,
                "" if outcome.duration_min is None else outcome.duration_min,
                outcome.arrival_at or "",
                outcome.provider or "",
                outcome.model_version or "",
                outcome.error_code or "",
                outcome.error_reason or "",
            ]
        )
    return buffer.getvalue()
