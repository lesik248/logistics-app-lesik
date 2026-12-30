from __future__ import annotations

from collections.abc import Callable

from sqlalchemy.ext.asyncio import AsyncSession

from logistics_app_lesik.config import Config
from logistics_app_lesik.forecasting.service import ForecastService
from logistics_app_lesik.facades.jobs_facade import JobsFacade
from logistics_app_lesik.jobs.app.parser import CsvJobParser
from logistics_app_lesik.jobs.app.processor import ChunkProcessor
from logistics_app_lesik.jobs.app.producer import JobProducer, OutboxRelay
from logistics_app_lesik.jobs.infrastructure.database.repository import (
    SqlAlchemyJobRepository,
    SqlAlchemyRowResultsRepository,
)
from logistics_app_lesik.jobs.interfaces import (
    ChunkConsumer,
    JobParser,
    JobRepository,
    MessagePublisher,
    RowResultsRepository,
)
from logistics_app_lesik.jobs.worker import JobWorker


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
