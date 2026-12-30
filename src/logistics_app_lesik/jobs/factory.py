from __future__ import annotations

from typing import Any, Protocol
from collections.abc import Callable, Sequence, Awaitable

from sqlalchemy.ext.asyncio import AsyncSession

from logistics_app_lesik.config import Config
from logistics_app_lesik.forecasting.service import ForecastService
from logistics_app_lesik.jobs.jobs_facade import JobsFacade
from logistics_app_lesik.jobs.models import (
    ChunkMessage,
    ExistingJob,
    JobSnapshot,
    PendingChunk,
    RawJobRow,
    RowOutcome,
)
from logistics_app_lesik.jobs.parser import CsvJobParser
from logistics_app_lesik.jobs.processor import ChunkProcessor
from logistics_app_lesik.jobs.producer import JobProducer, OutboxRelay
from logistics_app_lesik.jobs.repository import (
    SqlAlchemyJobRepository,
    SqlAlchemyRowResultsRepository,
)
from logistics_app_lesik.jobs.worker import JobWorker


class JobParser(Protocol):
    """Разбор загруженного CSV в сырые строки задания."""

    def parse(self, csv_bytes: bytes) -> list[RawJobRow]: ...


class JobRepository(Protocol):
    async def find_by_idempotency_key(self, idempotency_key: str) -> ExistingJob | None: ...

    async def create_job(
        self,
        *,
        job_id: str,
        idempotency_key: str,
        content_hash: str,
        rows: Sequence[RawJobRow],
        chunks: Sequence[ChunkMessage],
    ) -> list[str]:
        """Создаёт задание, строки и записи Outbox одной транзакцией.

        Возвращает идентификаторы записей Outbox в порядке chunks.
        При конкурентной вставке с тем же ключом бросает IdempotencyKeyTakenError.
        """
        ...

    async def get_snapshot(self, job_id: str) -> JobSnapshot:
        """Возвращает состояние задания с прогрессом; JobNotFoundError, если его нет."""
        ...

    async def mark_running(self, job_id: str) -> None:
        """Переводит QUEUED-задание в RUNNING при старте обработки."""
        ...

    async def recompute_status(self, job_id: str) -> None:
        """Пересчитывает статус по счётчикам итогов строк."""
        ...

    async def pending_chunks(self, limit: int) -> list[PendingChunk]:
        """Неопубликованные записи Outbox для повторной отправки."""
        ...

    async def mark_chunks_published(self, outbox_ids: Sequence[str]) -> None: ...


class RowResultsRepository(Protocol):
    """Хранилище итогов обработки строк.

    Идемпотентно: повторная обработка порции не создаёт дубликаты и не меняет прогресс.
    """

    async def save_outcomes(self, outcomes: Sequence[RowOutcome]) -> None: ...

    async def ordered_outcomes(self, job_id: str) -> list[RowOutcome]:
        """Итоги строк в исходном порядке строк."""
        ...
        

class MessagePublisher(Protocol):
    """Публикация сообщений в брокер."""

    async def publish_chunk(self, payload: dict[str, Any]) -> None: ...

    async def publish_dead_letter(self, payload: dict[str, Any]) -> None: ...


class ChunkConsumer(Protocol):
    """Потребление порций; запускается отдельным процессом воркера."""

    async def consume(self, handler: Callable[[dict[str, Any]], Awaitable[None]]) -> None:
        """Работает бесконечно, передаёт тело сообщения обработчику и подтверждает его."""
        ...


class JobsFactory:
    """Сборка компонентов заданий по конфигурации.

    API-процесс получает фасад и OutboxRelay, процесс воркера — JobWorker.
    Оба переиспользуют один и тот же компонент прогнозирования из первой задачи.
    """

    @staticmethod
    def build_jobs_facade(
        *,
        settings: Config,
        session_factory: Callable[[], AsyncSession],
        publisher: MessagePublisher,
    ) -> JobsFacade:
        jobs_repository = SqlAlchemyJobRepository(session_factory)
        producer = JobProducer(
            parser=CsvJobParser(max_rows=settings.jobs_max_csv_rows),
            repository=jobs_repository,
            publisher=publisher,
            chunk_size=settings.jobs_chunk_size,
        )
        return JobsFacade(
            producer=producer,
            jobs_repository=jobs_repository,
            results_repository=SqlAlchemyRowResultsRepository(session_factory),
        )

    @staticmethod
    def build_outbox_relay(
        *,
        settings: Config,
        session_factory: Callable[[], AsyncSession],
        publisher: MessagePublisher,
    ) -> OutboxRelay:
        return OutboxRelay(
            repository=SqlAlchemyJobRepository(session_factory),
            publisher=publisher,
            poll_interval_sec=settings.outbox_poll_interval_sec,
            batch_size=settings.outbox_batch_size,
        )

    @staticmethod
    def build_job_worker(
        *,
        settings: Config,
        session_factory: Callable[[], AsyncSession],
        consumer: ChunkConsumer,
        publisher: MessagePublisher,
        forecast_service: ForecastService,
    ) -> JobWorker:
        processor = ChunkProcessor(
            jobs_repository=SqlAlchemyJobRepository(session_factory),
            results_repository=SqlAlchemyRowResultsRepository(session_factory),
            forecast_service=forecast_service,
        )
        return JobWorker(
            consumer=consumer,
            processor=processor,
            publisher=publisher,
            retries=settings.jobs_worker_retries,
            retry_base_delay_sec=settings.jobs_worker_retry_base_delay_sec,
        )
