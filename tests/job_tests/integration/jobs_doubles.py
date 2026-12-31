"""In-memory двойники PostgreSQL и RabbitMQ для интеграционных тестов заданий.

Хранилище воспроизводит семантику реальной связки: уникальность
idempotency_key, идемпотентная вставка итогов по (job_id, row_number) —
как on_conflict_do_nothing, и пересчёт статуса по той же формуле,
что и в боевом репозитории (_derived_status).
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from uuid import uuid4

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
from logistics_app_lesik.facades.jobs_facade import JobsFacade
from logistics_app_lesik.jobs.app.parser import CsvJobParser
from logistics_app_lesik.jobs.app.processor import ChunkProcessor
from logistics_app_lesik.jobs.app.producer import JobProducer, OutboxRelay
from logistics_app_lesik.jobs.infrastructure.database.repository import _derived_status

VALID_HEADER = "trip_id,route_id,distance_km,base_duration_min,departure_at,vehicle_type"


def valid_csv(row_count: int) -> bytes:
    """Полностью верный CSV с row_count строками."""
    lines = [VALID_HEADER]
    for i in range(1, row_count + 1):
        lines.append(f"T-{i},WAW-POZ,310,195,2026-12-28T08:00:00+01:00,truck")
    return "\r\n".join(lines).encode("utf-8")


def csv_with_invalid_value_rows(valid_count: int, invalid_count: int) -> bytes:
    """Частично неправильный CSV: сначала верные строки, затем ошибочные значения."""
    lines = [VALID_HEADER]
    for i in range(1, valid_count + 1):
        lines.append(f"T-{i},WAW-POZ,310,195,2026-12-28T08:00:00+01:00,truck")
    for i in range(1, invalid_count + 1):
        lines.append(f"BAD-{i},WAW-POZ,abc,195,2026-12-28T08:00:00+01:00,truck")
    return "\r\n".join(lines).encode("utf-8")


def fully_invalid_csv(row_count: int) -> bytes:
    """Структурно верный CSV, где каждая строка содержит ошибочные значения."""
    lines = [VALID_HEADER]
    for i in range(1, row_count + 1):
        lines.append(f"BAD-{i},WAW-POZ,abc,soon,2026-12-28T08:00:00,spaceship")
    return "\r\n".join(lines).encode("utf-8")


class InMemoryJobsDatabase:
    """Совместное состояние хранилищ заданий, строк, итогов и Outbox."""

    def __init__(self) -> None:
        self.jobs: dict[str, dict[str, Any]] = {}
        self.idempotency_index: dict[str, str] = {}
        self.rows: dict[str, dict[int, RawJobRow]] = {}
        self.results: dict[tuple[str, int], RowOutcome] = {}
        self.outbox: dict[str, dict[str, Any]] = {}

    def succeeded(self, job_id: str) -> int:
        return sum(
            1
            for (jid, _), outcome in self.results.items()
            if jid == job_id and outcome.is_ok
        )

    def failed(self, job_id: str) -> int:
        return sum(
            1
            for (jid, _), outcome in self.results.items()
            if jid == job_id and not outcome.is_ok
        )


class InMemoryJobRepository:
    """JobRepository поверх InMemoryJobsDatabase с семантикой PostgreSQL."""

    def __init__(self, db: InMemoryJobsDatabase) -> None:
        self._db = db

    async def find_by_idempotency_key(self, idempotency_key: str) -> ExistingJob | None:
        job_id = self._db.idempotency_index.get(idempotency_key)
        if job_id is None:
            return None
        job = self._db.jobs[job_id]
        return ExistingJob(
            job_id=job_id,
            content_hash=job["content_hash"],
            status=JobStatus(job["status"]),
        )

    async def create_job(
        self,
        *,
        job_id: str,
        idempotency_key: str,
        content_hash: str,
        rows,
        chunks,
    ) -> list[str]:
        if idempotency_key in self._db.idempotency_index:
            raise IdempotencyKeyTakenError("duplicate idempotency_key")
        self._db.jobs[job_id] = {
            "idempotency_key": idempotency_key,
            "content_hash": content_hash,
            "status": JobStatus.QUEUED.value,
            "total_rows": len(rows),
        }
        self._db.idempotency_index[idempotency_key] = job_id
        self._db.rows[job_id] = {row.row_number: row for row in rows}
        outbox_ids = []
        for chunk in chunks:
            outbox_id = str(uuid4())
            self._db.outbox[outbox_id] = {
                "job_id": job_id,
                "chunk_index": chunk.chunk_index,
                "payload": chunk.to_payload(),
                "published": False,
            }
            outbox_ids.append(outbox_id)
        return outbox_ids

    async def get_snapshot(self, job_id: str) -> JobSnapshot:
        job = self._db.jobs.get(job_id)
        if job is None:
            raise JobNotFoundError(job_id)
        return JobSnapshot(
            job_id=job_id,
            status=JobStatus(job["status"]),
            total_rows=job["total_rows"],
            succeeded_rows=self._db.succeeded(job_id),
            failed_rows=self._db.failed(job_id),
        )

    async def mark_running(self, job_id: str) -> None:
        job = self._db.jobs[job_id]
        if job["status"] == JobStatus.QUEUED.value:
            job["status"] = JobStatus.RUNNING.value

    async def recompute_status(self, job_id: str) -> None:
        job = self._db.jobs[job_id]
        status = _derived_status(
            job["total_rows"], self._db.succeeded(job_id), self._db.failed(job_id)
        )
        job["status"] = status.value

    async def pending_chunks(self, limit: int) -> list[PendingChunk]:
        pending = [
            (outbox_id, entry)
            for outbox_id, entry in self._db.outbox.items()
            if not entry["published"]
        ][:limit]
        return [
            PendingChunk(outbox_id=outbox_id, payload=entry["payload"])
            for outbox_id, entry in pending
        ]

    async def mark_chunks_published(self, outbox_ids) -> None:
        for outbox_id in outbox_ids:
            self._db.outbox[outbox_id]["published"] = True


class InMemoryRowResultsRepository:
    """RowResultsRepository: вставка идемпотентна по (job_id, row_number)."""

    def __init__(self, db: InMemoryJobsDatabase) -> None:
        self._db = db

    async def save_outcomes(self, outcomes) -> None:
        for outcome in outcomes:
            # on_conflict_do_nothing: уже сохранённые строки не затираются.
            self._db.results.setdefault((outcome.job_id, outcome.row_number), outcome)

    async def ordered_outcomes(self, job_id: str) -> list[RowOutcome]:
        return [
            self._db.results[key]
            for key in sorted(self._db.results)
            if key[0] == job_id
        ]


class InMemoryBroker:
    """Издатель-двойник RabbitMQ: очереди порций и DLQ в памяти."""

    def __init__(self) -> None:
        self.published_chunks: list[dict] = []
        self.dead_letters: list[dict] = []
        self.down = False

    async def publish_chunk(self, payload: dict) -> None:
        if self.down:
            raise ConnectionError("broker unavailable")
        self.published_chunks.append(payload)

    async def publish_dead_letter(self, payload: dict) -> None:
        if self.down:
            raise ConnectionError("broker unavailable")
        self.dead_letters.append(payload)


class InMemoryConsumer:
    """Потребитель-двойник: запоминает handler для ручной доставки сообщений."""

    def __init__(self) -> None:
        self.handler = None

    async def consume(self, handler) -> None:
        self.handler = handler


class StubForecastService:
    """Прогноз-двойник: duration = base + 10, опционально ломается."""

    def __init__(self, failures_before_success: int = 0, always_fail: bool = False) -> None:
        self.failures_before_success = failures_before_success
        self.always_fail = always_fail
        self.calls = 0

    async def predict(self, payload):
        from logistics_app_lesik.domain.models import ForecastResult

        self.calls += 1
        if self.always_fail or self.calls <= self.failures_before_success:
            raise RuntimeError("forecast backend down")
        duration = payload.base_duration_min + 10
        return ForecastResult(
            duration_min=duration,
            arrival_at=payload.departure_at + timedelta(minutes=duration),
            provider="external",
            model_version="external-v1",
        )


class JobsPipeline:
    """Собранный конвейер заданий: продюсер + воркер + релей + фасад."""

    def __init__(
        self,
        *,
        chunk_size: int = 100,
        max_rows: int = 10_000,
        retries: int = 3,
        retry_base_delay_sec: float = 0.001,
        outbox_batch_size: int = 100,
        forecast: StubForecastService | None = None,
    ) -> None:
        self.db = InMemoryJobsDatabase()
        self.broker = InMemoryBroker()
        self.consumer = InMemoryConsumer()
        self.forecast = forecast or StubForecastService()

        jobs_repository = InMemoryJobRepository(self.db)
        results_repository = InMemoryRowResultsRepository(self.db)

        self.producer = JobProducer(
            parser=CsvJobParser(max_rows=max_rows),
            repository=jobs_repository,
            publisher=self.broker,
            chunk_size=chunk_size,
        )
        self.facade = JobsFacade(
            producer=self.producer,
            jobs_repository=jobs_repository,
            results_repository=results_repository,
        )
        processor = ChunkProcessor(
            jobs_repository=jobs_repository,
            results_repository=results_repository,
            forecast_service=self.forecast,
        )
        from logistics_app_lesik.jobs.worker import JobWorker

        self.worker = JobWorker(
            consumer=self.consumer,
            processor=processor,
            publisher=self.broker,
            retries=retries,
            retry_base_delay_sec=retry_base_delay_sec,
        )
        self.relay = OutboxRelay(
            repository=jobs_repository,
            publisher=self.broker,
            poll_interval_sec=1.0,
            batch_size=outbox_batch_size,
        )

    async def start_worker(self) -> None:
        # consume() двойника возвращается сразу, обработка управляется вручную.
        await self.worker.run()

    async def deliver_published_chunks(self, times: int = 1) -> None:
        """Доставляет все опубликованные порции воркеру (как брокер)."""
        assert self.consumer.handler is not None, "worker.run() must be started"
        for _ in range(times):
            for payload in list(self.broker.published_chunks):
                await self.consumer.handler(payload)

    async def deliver_chunk(self, chunk_index: int) -> None:
        """Доставляет одну конкретную порцию (для повторной доставки)."""
        payload = next(
            p for p in self.broker.published_chunks if p["chunk_index"] == chunk_index
        )
        await self.consumer.handler(payload)
