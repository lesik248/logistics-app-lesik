from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import Any, Protocol

from logistics_app_lesik.domain.job_models import (
    ChunkMessage,
    ExistingJob,
    JobSnapshot,
    PendingChunk,
    RawJobRow,
    RowOutcome,
)


class JobParser(Protocol):
    def parse(self, csv_bytes: bytes) -> list[RawJobRow]: ...


class JobRepository(Protocol):
    async def find_by_idempotency_key(self, idempotency_key: str) -> ExistingJob | None: ...
    async def create_job(
        self, *, job_id: str, idempotency_key: str, content_hash: str,
        rows: Sequence[RawJobRow], chunks: Sequence[ChunkMessage],
    ) -> list[str]: ...
    async def get_snapshot(self, job_id: str) -> JobSnapshot: ...
    async def mark_running(self, job_id: str) -> None: ...
    async def recompute_status(self, job_id: str) -> None: ...
    async def pending_chunks(self, limit: int) -> list[PendingChunk]: ...
    async def mark_chunks_published(self, outbox_ids: Sequence[str]) -> None: ...


class RowResultsRepository(Protocol):
    async def save_outcomes(self, outcomes: Sequence[RowOutcome]) -> None: ...
    async def ordered_outcomes(self, job_id: str) -> list[RowOutcome]: ...


class MessagePublisher(Protocol):
    async def publish_chunk(self, payload: dict[str, Any]) -> None: ...
    async def publish_dead_letter(self, payload: dict[str, Any]) -> None: ...


class ChunkConsumer(Protocol):
    async def consume(self, handler: Callable[[dict[str, Any]], Awaitable[None]]) -> None: ...
