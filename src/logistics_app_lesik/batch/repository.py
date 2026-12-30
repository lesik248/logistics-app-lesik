from __future__ import annotations

from typing import Protocol
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from typing import Any
from uuid import uuid4

from sqlalchemy import (
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy import DateTime, ForeignKey, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from logistics_app_lesik.api.routers.jobs import JobStatus
from logistics_app_lesik.api.routers.jobs import (
    JobConflictError,
    JobNotFoundError,
    JobStatus,
    JobStatusResponse,
)
from logistics_app_lesik.batch.csv_parser import ParsedBatchFile

class Base(DeclarativeBase):
    pass


class BatchJob(Base):
    __tablename__ = "batch_jobs"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(255), unique=True, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default=JobStatus.QUEUED.value)
    total_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    succeeded_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class BatchJobRow(Base):
    __tablename__ = "batch_job_rows"
    __table_args__ = (UniqueConstraint("job_id", "row_number", name="uq_job_row"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("batch_jobs.id", ondelete="CASCADE"), nullable=False
    )
    row_number: Mapped[int] = mapped_column(Integer, nullable=False)
    trip_id: Mapped[str] = mapped_column(String(128), nullable=False)
    raw_json: Mapped[str] = mapped_column(Text, nullable=False)
    preset_error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    preset_error_message: Mapped[str | None] = mapped_column(Text, nullable=True)


class BatchJobResult(Base):
    __tablename__ = "batch_job_results"
    __table_args__ = (UniqueConstraint("job_id", "row_number", name="uq_result_job_row"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("batch_jobs.id", ondelete="CASCADE"), nullable=False
    )
    row_number: Mapped[int] = mapped_column(Integer, nullable=False)
    trip_id: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    duration_min: Mapped[str | None] = mapped_column(String(32), nullable=True)
    arrival_at: Mapped[str | None] = mapped_column(String(64), nullable=True)
    provider: Mapped[str | None] = mapped_column(String(32), nullable=True)
    model_version: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)


class OutboxMessage(Base):
    __tablename__ = "outbox_messages"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    job_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("batch_jobs.id", ondelete="CASCADE"), nullable=False
    )
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


@dataclass(frozen=True)
class JobRowRecord:
    row_number: int
    trip_id: str
    raw_data: dict[str, Any]
    preset_error_code: str | None
    preset_error_message: str | None


class BatchRepository(Protocol):
    async def create_job_with_outbox(
        self,
        *,
        idempotency_key: str,
        parsed: ParsedBatchFile,
        chunk_size: int,
    ) -> tuple[str, JobStatus, list[dict[str, Any]]]: ...

    async def claim_pending_outbox(self, *, limit: int = 100) -> list[dict[str, Any]]: ...

    async def mark_outbox_published(self, message_ids: list[str]) -> None: ...

    async def get_rows(self, *, job_id: str, row_numbers: list[int]) -> list[JobRowRecord]: ...

    async def save_results_and_refresh_status(
        self,
        *,
        job_id: str,
        results: list[dict[str, Any]],
    ) -> None: ...

    async def get_job_status(self, job_id: str) -> JobStatusResponse: ...

    async def get_results_ordered(self, job_id: str) -> list[BatchJobResult]: ...
    
    
class PostgresBatchRepository:
    def __init__(self, *, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def create_job_with_outbox(
        self,
        *,
        idempotency_key: str,
        parsed: ParsedBatchFile,
        chunk_size: int,
    ) -> tuple[str, JobStatus, list[dict[str, Any]]]:
        job_id = str(uuid4())
        now = datetime.now(timezone.utc)
        outbox_items: list[dict[str, Any]] = []

        async with self._session_factory() as session:
            async with session.begin():
                existing = (
                    await session.execute(
                        select(BatchJob).where(BatchJob.idempotency_key == idempotency_key)
                    )
                ).scalar_one_or_none()
                if existing is not None:
                    if existing.content_hash != parsed.content_hash:
                        raise JobConflictError("Idempotency-Key already used with different payload")
                    return existing.id, JobStatus(existing.status), []

                job = BatchJob(
                    id=job_id,
                    idempotency_key=idempotency_key,
                    content_hash=parsed.content_hash,
                    status=JobStatus.QUEUED.value,
                    total_rows=parsed.total_rows,
                    succeeded_rows=0,
                    failed_rows=0,
                    created_at=now,
                )
                session.add(job)

                row_objects = [
                    BatchJobRow(
                        job_id=job_id,
                        row_number=row.row_number,
                        trip_id=row.trip_id,
                        raw_json=json.dumps(row.raw_payload, ensure_ascii=False),
                        preset_error_code=row.error_code,
                        preset_error_message=row.error_message,
                    )
                    for row in parsed.rows
                ]
                session.add_all(row_objects)

                for chunk_index, start in enumerate(range(0, len(parsed.rows), chunk_size)):
                    chunk_rows = parsed.rows[start : start + chunk_size]
                    msg_payload = {
                        "job_id": job_id,
                        "chunk_index": chunk_index,
                        "row_numbers": [r.row_number for r in chunk_rows],
                        "attempt": 0,
                    }
                    msg_id = str(uuid4())
                    session.add(
                        OutboxMessage(
                            id=msg_id,
                            job_id=job_id,
                            payload_json=json.dumps(msg_payload),
                            published_at=None,
                            attempts=0,
                        )
                    )
                    outbox_items.append({"id": msg_id, "payload": msg_payload})

                try:
                    await session.flush()
                except IntegrityError as exc:
                    raise JobConflictError("Concurrent duplicate idempotency key") from exc

        return job_id, JobStatus.QUEUED, outbox_items

    async def claim_pending_outbox(self, *, limit: int = 100) -> list[dict[str, Any]]:
        async with self._session_factory() as session:
            async with session.begin():
                stmt = (
                    select(OutboxMessage)
                    .where(OutboxMessage.published_at.is_(None))
                    .order_by(OutboxMessage.id)
                    .limit(limit)
                    .with_for_update(skip_locked=True)
                )
                msgs = list((await session.execute(stmt)).scalars().all())
                claimed = [
                    {"id": m.id, "payload": json.loads(m.payload_json), "attempts": m.attempts}
                    for m in msgs
                ]
                for m in msgs:
                    m.attempts += 1
        return claimed

    async def mark_outbox_published(self, message_ids: list[str]) -> None:
        if not message_ids:
            return
        now = datetime.now(timezone.utc)
        async with self._session_factory() as session:
            async with session.begin():
                stmt = select(OutboxMessage).where(OutboxMessage.id.in_(message_ids))
                for msg in (await session.execute(stmt)).scalars().all():
                    msg.published_at = now

    async def get_rows(self, *, job_id: str, row_numbers: list[int]) -> list[JobRowRecord]:
        async with self._session_factory() as session:
            stmt = (
                select(BatchJobRow)
                .where(BatchJobRow.job_id == job_id, BatchJobRow.row_number.in_(row_numbers))
                .order_by(BatchJobRow.row_number)
            )
            rows = (await session.execute(stmt)).scalars().all()
            return [
                JobRowRecord(
                    row_number=r.row_number,
                    trip_id=r.trip_id,
                    raw_data=json.loads(r.raw_json),
                    preset_error_code=r.preset_error_code,
                    preset_error_message=r.preset_error_message,
                )
                for r in rows
            ]

    async def save_results_and_refresh_status(
        self,
        *,
        job_id: str,
        results: list[dict[str, Any]],
    ) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                if results:
                    stmt = insert(BatchJobResult).values(results)
                    stmt = stmt.on_conflict_do_nothing(
                        index_elements=["job_id", "row_number"]
                    )
                    await session.execute(stmt)

                job = (
                    await session.execute(select(BatchJob).where(BatchJob.id == job_id))
                ).scalar_one_or_none()
                if job is None:
                    return

                counts = (
                    await session.execute(
                        text(
                            """
                            SELECT
                                COUNT(*) FILTER (WHERE status = 'ok') AS ok_cnt,
                                COUNT(*) FILTER (WHERE status = 'error') AS err_cnt
                            FROM batch_job_results
                            WHERE job_id = :job_id
                            """
                        ),
                        {"job_id": job_id},
                    )
                ).one()
                ok_cnt = int(counts.ok_cnt or 0)
                err_cnt = int(counts.err_cnt or 0)
                job.succeeded_rows = ok_cnt
                job.failed_rows = err_cnt

                done = ok_cnt + err_cnt
                if done == 0:
                    job.status = JobStatus.QUEUED.value
                elif done < job.total_rows:
                    job.status = JobStatus.RUNNING.value
                elif err_cnt == 0:
                    job.status = JobStatus.COMPLETED.value
                elif ok_cnt == 0:
                    job.status = JobStatus.FAILED.value
                else:
                    job.status = JobStatus.PARTIAL.value

    async def get_job_status(self, job_id: str) -> JobStatusResponse:
        async with self._session_factory() as session:
            job = (
                await session.execute(select(BatchJob).where(BatchJob.id == job_id))
            ).scalar_one_or_none()
            if job is None:
                raise JobNotFoundError(job_id)
            return JobStatusResponse(
                job_id=job.id,
                status=JobStatus(job.status),
                total_rows=job.total_rows,
                succeeded_rows=job.succeeded_rows,
                failed_rows=job.failed_rows,
            )

    async def get_results_ordered(self, job_id: str) -> list[BatchJobResult]:
        async with self._session_factory() as session:
            stmt = (
                select(BatchJobResult)
                .where(BatchJobResult.job_id == job_id)
                .order_by(BatchJobResult.row_number)
            )
            return list((await session.execute(stmt)).scalars().all())