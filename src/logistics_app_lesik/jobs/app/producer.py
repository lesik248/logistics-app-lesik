from __future__ import annotations

import asyncio
import hashlib
import logging
from collections.abc import Sequence
from uuid import uuid4

from logistics_app_lesik.domain.job_exceptions import (
    IdempotencyKeyTakenError,
    JobConflictError,
)
from logistics_app_lesik.jobs.interfaces import (
    JobParser,
    JobRepository,
    MessagePublisher,
)
from logistics_app_lesik.domain.job_models import ChunkMessage, ExistingJob, JobStatus, RawJobRow

logger = logging.getLogger(__name__)


class JobProducer:
    """Приём задания: разбор CSV, идемпотентное сохранение и попытка публикации порций.

    Задание, строки и записи Outbox сохраняются одной транзакцией; при недоступности
    брокера сообщения остаются в Outbox и отправяются позже через OutboxRelay.
    """

    def __init__(
        self,
        *,
        parser: JobParser,
        repository: JobRepository,
        publisher: MessagePublisher,
        chunk_size: int,
    ) -> None:
        self._parser = parser
        self._repository = repository
        self._publisher = publisher
        self._chunk_size = chunk_size

    async def submit(
        self, *, idempotency_key: str, csv_bytes: bytes
    ) -> tuple[str, JobStatus]:
        content_hash = _content_hash(csv_bytes)

        existing = await self._repository.find_by_idempotency_key(idempotency_key)
        if existing is not None:
            return _replay_result(existing, content_hash)

        job_id = str(uuid4())
        rows = self._parser.parse(csv_bytes)
        chunks = self._chunks(job_id, rows)
        try:
            outbox_ids = await self._repository.create_job(
                job_id=job_id,
                idempotency_key=idempotency_key,
                content_hash=content_hash,
                rows=rows,
                chunks=chunks,
            )
        except IdempotencyKeyTakenError:
            # Конкурентный запрос с тем же ключом успел первым — вернём его задание.
            existing = await self._repository.find_by_idempotency_key(idempotency_key)
            if existing is None:
                raise
            return _replay_result(existing, content_hash)

        await self._publish_chunks(job_id, chunks, outbox_ids)
        logger.info(
            "job_submitted",
            extra={"job_id": job_id, "rows": len(rows), "chunks": len(chunks)},
        )
        return job_id, JobStatus.QUEUED

    def _chunks(self, job_id: str, rows: Sequence[RawJobRow]) -> list[ChunkMessage]:
        bounds = range(0, len(rows), self._chunk_size)
        return [
            ChunkMessage(
                job_id=job_id,
                chunk_index=index,
                rows=rows[start : start + self._chunk_size],
            )
            for index, start in enumerate(bounds)
        ]

    async def _publish_chunks(
        self,
        job_id: str,
        chunks: Sequence[ChunkMessage],
        outbox_ids: Sequence[str],
    ) -> None:
        for outbox_id, chunk in zip(outbox_ids, chunks):
            try:
                await self._publisher.publish_chunk(chunk.to_payload())
            except Exception:
                logger.warning(
                    "chunk_publish_deferred",
                    extra={"job_id": job_id, "chunk_index": chunk.chunk_index},
                )
                return
            await self._repository.mark_chunks_published([outbox_id])


class OutboxRelay:
    """Периодическая отправка порций, не опубликованных из-за недоступности брокера."""

    def __init__(
        self,
        *,
        repository: JobRepository,
        publisher: MessagePublisher,
        poll_interval_sec: float,
        batch_size: int,
    ) -> None:
        self._repository = repository
        self._publisher = publisher
        self._poll_interval_sec = poll_interval_sec
        self._batch_size = batch_size

    async def run(self) -> None:
        while True:
            try:
                await self.republish_pending()
            except Exception:
                logger.warning("outbox_relay_error", exc_info=True)
            await asyncio.sleep(self._poll_interval_sec)

    async def republish_pending(self) -> int:
        chunks = await self._repository.pending_chunks(self._batch_size)
        for chunk in chunks:
            await self._publisher.publish_chunk(chunk.payload)
            await self._repository.mark_chunks_published([chunk.outbox_id])
        if chunks:
            logger.info("outbox_replayed", extra={"count": len(chunks)})
        return len(chunks)


def _content_hash(csv_bytes: bytes) -> str:
    return hashlib.sha256(csv_bytes).hexdigest()


def _replay_result(existing: ExistingJob, content_hash: str) -> tuple[str, JobStatus]:
    if existing.content_hash != content_hash:
        raise JobConflictError("Idempotency-Key already used with a different CSV file")
    return existing.job_id, existing.status
