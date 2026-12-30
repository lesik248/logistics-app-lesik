from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from uuid import uuid4

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from logistics_app_lesik.jobs.infrastructure.database.db_models import (
    JobORM,
    JobOutboxORM,
    JobRowORM,
    JobRowResultORM,
)
from logistics_app_lesik.domain.job_exceptions import (
    IdempotencyKeyTakenError,
    JobNotFoundError,
)
from logistics_app_lesik.domain.job_models import (
    ChunkMessage,
    ExistingJob,
    JobSnapshot,
    JobStatus,
    PendingChunk,
    RawJobRow,
    RowOutcome,
)

logger = logging.getLogger(__name__)


class SqlAlchemyJobRepository:
    """Хранилище заданий в PostgreSQL; каждый метод — отдельная транзакция."""

    def __init__(self, session_factory: Callable[[], AsyncSession]) -> None:
        self._session_factory = session_factory

    async def find_by_idempotency_key(self, idempotency_key: str) -> ExistingJob | None:
        async with self._session_factory() as session:
            job = await session.scalar(
                select(JobORM).where(JobORM.idempotency_key == idempotency_key)
            )
        if job is None:
            return None
        return ExistingJob(
            job_id=job.id,
            content_hash=job.content_hash,
            status=JobStatus(job.status),
        )

    async def create_job(
        self,
        *,
        job_id: str,
        idempotency_key: str,
        content_hash: str,
        rows: Sequence[RawJobRow],
        chunks: Sequence[ChunkMessage],
    ) -> list[str]:
        outbox_ids = [str(uuid4()) for _ in chunks]
        try:
            async with self._session_factory() as session:
                async with session.begin():
                    session.add(JobORM(
                        id=job_id,
                        idempotency_key=idempotency_key,
                        content_hash=content_hash,
                        status=JobStatus.QUEUED.value,
                        total_rows=len(rows),
                    ))
                    session.add_all(self._row_models(job_id, rows))
                    session.add_all(self._outbox_models(job_id, chunks, outbox_ids))
        except IntegrityError as exc:
            raise IdempotencyKeyTakenError(str(exc)) from exc
        return outbox_ids

    async def get_snapshot(self, job_id: str) -> JobSnapshot:
        async with self._session_factory() as session:
            job = await session.scalar(select(JobORM).where(JobORM.id == job_id))
            if job is None:
                raise JobNotFoundError(job_id)
            succeeded, failed = await self._counted(session, job_id)
        return JobSnapshot(
            job_id=job_id,
            status=JobStatus(job.status),
            total_rows=job.total_rows,
            succeeded_rows=succeeded,
            failed_rows=failed,
        )

    async def mark_running(self, job_id: str) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(
                    update(JobORM)
                    .where(JobORM.id == job_id, JobORM.status == JobStatus.QUEUED.value)
                    .values(status=JobStatus.RUNNING.value)
                )

    async def recompute_status(self, job_id: str) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                job = await session.scalar(select(JobORM).where(JobORM.id == job_id))
                if job is None:
                    raise JobNotFoundError(job_id)
                succeeded, failed = await self._counted(session, job_id)
                job.status = _derived_status(job.total_rows, succeeded, failed).value

    async def pending_chunks(self, limit: int) -> list[PendingChunk]:
        async with self._session_factory() as session:
            entries = (await session.scalars(
                select(JobOutboxORM)
                .where(JobOutboxORM.published.is_(False))
                .order_by(JobOutboxORM.created_at, JobOutboxORM.id)
                .limit(limit)
            )).all()
        return [
            PendingChunk(outbox_id=entry.id, payload=entry.payload) for entry in entries
        ]

    async def mark_chunks_published(self, outbox_ids: Sequence[str]) -> None:
        if not outbox_ids:
            return
        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(
                    update(JobOutboxORM)
                    .where(
                        JobOutboxORM.id.in_(outbox_ids),
                        JobOutboxORM.published.is_(False),
                    )
                    .values(published=True, published_at=datetime.now(timezone.utc))
                )

    @staticmethod
    def _row_models(job_id: str, rows: Sequence[RawJobRow]) -> list[JobRowORM]:
        return [
            JobRowORM(
                job_id=job_id,
                row_number=row.row_number,
                trip_id=row.trip_id,
                route_id=row.route_id,
                distance_km=row.distance_km,
                base_duration_min=row.base_duration_min,
                departure_at=row.departure_at,
                vehicle_type=row.vehicle_type,
            )
            for row in rows
        ]

    @staticmethod
    def _outbox_models(
        job_id: str,
        chunks: Sequence[ChunkMessage],
        outbox_ids: Sequence[str],
    ) -> list[JobOutboxORM]:
        return [
            JobOutboxORM(
                id=outbox_id,
                job_id=job_id,
                chunk_index=chunk.chunk_index,
                payload=chunk.to_payload(),
            )
            for outbox_id, chunk in zip(outbox_ids, chunks)
        ]

    @staticmethod
    async def _counted(session: AsyncSession, job_id: str) -> tuple[int, int]:
        succeeded = await session.scalar(
            select(func.count())
            .select_from(JobRowResultORM)
            .where(JobRowResultORM.job_id == job_id, JobRowResultORM.is_ok.is_(True))
        )
        failed = await session.scalar(
            select(func.count())
            .select_from(JobRowResultORM)
            .where(JobRowResultORM.job_id == job_id, JobRowResultORM.is_ok.is_(False))
        )
        return succeeded or 0, failed or 0


def _derived_status(total: int, succeeded: int, failed: int) -> JobStatus:
    if succeeded + failed < total:
        return JobStatus.RUNNING
    if succeeded == 0:
        return JobStatus.FAILED
    if failed == 0:
        return JobStatus.COMPLETED
    return JobStatus.PARTIAL


class SqlAlchemyRowResultsRepository:
    """Хранилище итогов строк; вставка идемпотентна за счёт первичного ключа."""

    def __init__(self, session_factory: Callable[[], AsyncSession]) -> None:
        self._session_factory = session_factory

    async def save_outcomes(self, outcomes: Sequence[RowOutcome]) -> None:
        if not outcomes:
            return
        statement = (
            pg_insert(JobRowResultORM)
            .values([self._values(outcome) for outcome in outcomes])
            .on_conflict_do_nothing(index_elements=["job_id", "row_number"])
        )
        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(statement)

    async def ordered_outcomes(self, job_id: str) -> list[RowOutcome]:
        async with self._session_factory() as session:
            results = (await session.scalars(
                select(JobRowResultORM)
                .where(JobRowResultORM.job_id == job_id)
                .order_by(JobRowResultORM.row_number)
            )).all()
        return [self._to_outcome(result) for result in results]

    @staticmethod
    def _values(outcome: RowOutcome) -> dict:
        return {
            "job_id": outcome.job_id,
            "row_number": outcome.row_number,
            "trip_id": outcome.trip_id,
            "is_ok": outcome.is_ok,
            "duration_min": outcome.duration_min,
            "arrival_at": outcome.arrival_at,
            "provider": outcome.provider,
            "model_version": outcome.model_version,
            "error_code": outcome.error_code,
            "error_reason": outcome.error_reason,
        }

    @staticmethod
    def _to_outcome(result: JobRowResultORM) -> RowOutcome:
        return RowOutcome(
            job_id=result.job_id,
            row_number=result.row_number,
            trip_id=result.trip_id,
            is_ok=result.is_ok,
            duration_min=result.duration_min,
            arrival_at=result.arrival_at,
            provider=result.provider,
            model_version=result.model_version,
            error_code=result.error_code,
            error_reason=result.error_reason,
        )
