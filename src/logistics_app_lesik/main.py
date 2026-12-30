import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from fastapi import FastAPI
import httpx
import logging
import redis.asyncio as redis

from logistics_app_lesik.forecasting.factory import ForecastServiceFactory

from logistics_app_lesik.api.routers.jobs import router as v1_jobs
from logistics_app_lesik.api.routers.sessions import router as v1_sessions
from logistics_app_lesik.config import Config, get_config
from logistics_app_lesik.facades.session_forecast import SessionFacade
from logistics_app_lesik.jobs.infrastructure.database.db_factory import create_db_engine_and_session_factory
from logistics_app_lesik.jobs.factory import JobsFactory
from logistics_app_lesik.jobs.infrastructure.rabbitmq.publisher import RabbitMqPublisher
from logistics_app_lesik.storage.redis_cache import RedisForecastCache
from logistics_app_lesik.storage.redis_sessions import RedisSessionStore


def create_lifespan(config: Config):
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        redis_client = redis.from_url(
            config.redis_url,
            encoding="utf-8",
            decode_responses=True,
        )
        http_client = httpx.AsyncClient(
            timeout=config.external_model_timeout_sec
        )

        cache_store = RedisForecastCache(redis_client, ttl_sec=config.cache_ttl_sec)
        session_store = RedisSessionStore(
            redis_client,
            ttl_sec=config.session_ttl_sec,
            limit=config.session_history_limit
        )

        forecast_service = ForecastServiceFactory.build_forecast_service(
            settings=config,
            cache=cache_store,
            http_client=http_client,
        )
        facade = SessionFacade(
            session_store=session_store,
            forecast_service=forecast_service,
        )

        engine, session_factory = create_db_engine_and_session_factory(config.postgres_dsn)
        publisher = RabbitMqPublisher(
            url=config.rabbitmq_url,
            chunk_queue=config.jobs_chunk_queue,
            dead_letter_queue=config.jobs_dead_letter_queue,
        )
        await publisher.connect()
        jobs_facade = JobsFactory.build_jobs_facade(
            settings=config,
            session_factory=session_factory,
            publisher=publisher,
        )
        outbox_relay = JobsFactory.build_outbox_relay(
            settings=config,
            session_factory=session_factory,
            publisher=publisher,
        )
        relay_task = asyncio.create_task(outbox_relay.run())

        app.state.config = config
        app.state.redis = redis_client
        app.state.http_client = http_client
        app.state.session_facade = facade
        app.state.forecast_service = forecast_service
        app.state.jobs_facade = jobs_facade

        try:
            yield
        finally:
            relay_task.cancel()
            with suppress(asyncio.CancelledError):
                await relay_task
            await publisher.close()
            await engine.dispose()
            await http_client.aclose()
            await redis_client.aclose()

    return lifespan


cfg = get_config()

logging.basicConfig(
    level=cfg.logging_level.value,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

app = FastAPI(title="Logistics API", lifespan=create_lifespan(cfg))
app.include_router(v1_sessions)
app.include_router(v1_jobs)
