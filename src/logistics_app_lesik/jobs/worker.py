from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx
import redis.asyncio as redis

from logistics_app_lesik.jobs.interfaces import ChunkConsumer, MessagePublisher
from logistics_app_lesik.domain.job_models import ChunkMessage
from logistics_app_lesik.jobs.app.processor import ChunkProcessor

logger = logging.getLogger(__name__)


class JobWorker:
    """Воркер очереди: ретраит временные сбои порции, после исчерпания — DLQ.

    Повторная доставка порции безопасна: итоги строк идемпотентны по (job_id, row_number).
    """

    def __init__(
        self,
        *,
        consumer: ChunkConsumer,
        processor: ChunkProcessor,
        publisher: MessagePublisher,
        retries: int,
        retry_base_delay_sec: float,
    ) -> None:
        self._consumer = consumer
        self._processor = processor
        self._publisher = publisher
        self._retries = retries
        self._retry_base_delay_sec = retry_base_delay_sec

    async def run(self) -> None:
        await self._consumer.consume(self._handle_message)

    async def _handle_message(self, payload: dict[str, Any]) -> None:
        message = ChunkMessage.from_payload(payload)
        for attempt in range(self._retries + 1):
            try:
                await self._processor.process(message)
                return
            except Exception as exc:
                if attempt == self._retries:
                    await self._exhausted(message, payload, exc)
                    return
                delay = self._retry_base_delay_sec * (2**attempt)
                logger.warning(
                    "chunk_retry_scheduled",
                    extra={
                        "job_id": message.job_id,
                        "chunk_index": message.chunk_index,
                        "attempt": attempt + 1,
                        "next_delay_sec": delay,
                        "error": str(exc),
                    },
                )
                await asyncio.sleep(delay)

    async def _exhausted(
        self, message: ChunkMessage, payload: dict[str, Any], exc: Exception
    ) -> None:
        await self._publisher.publish_dead_letter(payload)
        await self._processor.fail_chunk(message, reason=str(exc))


# --- Точка входа процесса воркера: python -m logistics_app_lesik.jobs.worker ---


async def run_worker() -> None:
    """Собирает зависимости воркера и запускает бесконечное потребление."""
    from logistics_app_lesik.config import get_config
    from logistics_app_lesik.forecasting.factory import ForecastServiceFactory
    from logistics_app_lesik.jobs.infrastructure.rabbitmq.consumer import RabbitMqChunkConsumer
    from logistics_app_lesik.jobs.infrastructure.database.db_factory import create_db_engine_and_session_factory
    from logistics_app_lesik.jobs.factory import JobsFactory
    from logistics_app_lesik.jobs.infrastructure.rabbitmq.publisher import RabbitMqPublisher
    from logistics_app_lesik.storage.redis_cache import RedisForecastCache

    config = get_config()
    redis_client = redis.from_url(
        config.redis_url, encoding="utf-8", decode_responses=True
    )
    http_client = httpx.AsyncClient(timeout=config.external_model_timeout_sec)
    cache_store = RedisForecastCache(redis_client, ttl_sec=config.cache_ttl_sec)
    forecast_service = ForecastServiceFactory.build_forecast_service(
        settings=config, cache=cache_store, http_client=http_client
    )

    engine, session_factory = create_db_engine_and_session_factory(config.postgres_dsn)
    publisher = RabbitMqPublisher(
        url=config.rabbitmq_url,
        chunk_queue=config.jobs_chunk_queue,
        dead_letter_queue=config.jobs_dead_letter_queue,
    )
    await publisher.connect()
    consumer = RabbitMqChunkConsumer(
        url=config.rabbitmq_url,
        queue=config.jobs_chunk_queue,
        prefetch=config.jobs_worker_prefetch,
    )
    worker = JobsFactory.build_job_worker(
        settings=config,
        session_factory=session_factory,
        consumer=consumer,
        publisher=publisher,
        forecast_service=forecast_service,
    )

    logger.info("job_worker_started", extra={"queue": config.jobs_chunk_queue})
    try:
        await worker.run()
    finally:
        await publisher.close()
        await http_client.aclose()
        await redis_client.aclose()
        await engine.dispose()


def main() -> None:
    from logistics_app_lesik.config import get_config

    config = get_config()
    logging.basicConfig(
        level=config.logging_level.value,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
