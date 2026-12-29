from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from fastapi import FastAPI
import httpx
import redis.asyncio as redis
import logging

from logistics_app_lesik.forecasting.factory import ForecastServiceFactory 

from logistics_app_lesik.api.sessions import router as v1_sessions
from logistics_app_lesik.config import Config, get_config
from logistics_app_lesik.facades.session_forecast import SessionFacade
from logistics_app_lesik.forecasting.providers.local_model import LocalModel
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

        app.state.config = config
        app.state.redis = redis_client
        app.state.http_client = http_client
        app.state.session_facade = facade
        app.state.forecast_service = forecast_service

        try:
            yield
        finally:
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