import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from httpx import ASGITransport, AsyncClient
import pytest
import pytest_asyncio
import redis.asyncio as redis

from logistics_app_lesik.api.dependencies import get_session_facade
from logistics_app_lesik.domain.enums import VehicleType
from logistics_app_lesik.domain.models import ForecastInput, ForecastResult
from logistics_app_lesik.facades.session_forecast import (
    SessionFacade,
    SessionNotFoundError,
)
from logistics_app_lesik.main import app
from logistics_app_lesik.storage.redis_sessions import RedisSessionStore

REDIS_TEST_URL = "redis://localhost:6379/15"
SESSION_TTL_SEC = 1800
HISTORY_LIMIT = 10
SESSIONS_PREFIX = "/sessions" 


@dataclass
class _StubForecastService:
    async def predict(self, payload: ForecastInput) -> ForecastResult:
        duration_min = payload.base_duration_min + 12
        return ForecastResult(
            duration_min=duration_min,
            arrival_at=payload.departure_at + timedelta(minutes=duration_min),
            provider="external",
            model_version="external-v1",
            cache_hit=False,
            fallback_used=False,
            fallback_reason=None,
        )


@pytest_asyncio.fixture
async def redis_client() -> AsyncIterator[redis.Redis]:
    client = redis.from_url(REDIS_TEST_URL, encoding="utf-8", decode_responses=True)
    try:
        await client.flushdb()
        yield client
    finally:
        await client.flushdb()
        await client.aclose()


@pytest_asyncio.fixture
async def api_client(redis_client: redis.Redis) -> AsyncIterator[tuple[AsyncClient, redis.Redis]]:
    store = RedisSessionStore(redis_client, ttl_sec=SESSION_TTL_SEC, limit=HISTORY_LIMIT)
    service = _StubForecastService()

    facade = SessionFacade(session_store=store, forecast_service=service)  # type: ignore[arg-type]

    app.dependency_overrides[get_session_facade] = lambda: facade
    transport = ASGITransport(app=app)
    try:
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            yield client, redis_client
    finally:
        app.dependency_overrides.clear()


@pytest.mark.asyncio
async def test_session_lifecycle_history_limit_ttl_and_delete(
    api_client: tuple[AsyncClient, redis.Redis],
) -> None:
    client, r = api_client

    # 1. Создание сессии и проверка ключей meta / items + TTL
    created = await client.post(SESSIONS_PREFIX)
    assert created.status_code == 201
    session_id = created.json()["session_id"]

    meta_key = f"session:{session_id}:meta"
    items_key = f"session:{session_id}:items"

    assert await r.exists(meta_key) == 1
    ttl_after_create = await r.ttl(meta_key)
    assert 1700 <= ttl_after_create <= SESSION_TTL_SEC

    # 2. Искусственно «состарим» TTL, чтобы доказать продление при GET/POST
    await r.expire(meta_key, 120)
    await r.expire(items_key, 120)

    # 3. Добавляем 12 расчётов — история должна обрезаться до 10 последних
    base_departure = datetime(2026, 12, 28, 8, 0, tzinfo=timezone.utc)
    for idx in range(12):
        payload: dict[str, Any] = {
            "route_id": f"WAW-POZ-{idx}",
            "distance_km": 310,
            "base_duration_min": 195,
            "departure_at": (base_departure + timedelta(hours=idx)).isoformat(),
            "vehicle_type": VehicleType.TRUCK.value,
        }
        resp = await client.post(f"{SESSIONS_PREFIX}/{session_id}/predictions", json=payload)
        assert resp.status_code == 200

    assert await r.llen(items_key) == HISTORY_LIMIT
    ttl_after_posts = await r.ttl(meta_key)
    assert ttl_after_posts > 1700

    await r.expire(meta_key, 90)
    await r.expire(items_key, 90)

    history_resp = await client.get(f"{SESSIONS_PREFIX}/{session_id}")
    assert history_resp.status_code == 200
    items = history_resp.json()
    assert isinstance(items, list)
    assert len(items) == HISTORY_LIMIT
    assert items[0]["input"]["route_id"] == "WAW-POZ-2"
    assert items[-1]["input"]["route_id"] == "WAW-POZ-11"
    assert items[0]["result"]["provider"] == "external"
    assert await r.ttl(meta_key) > 1700

    deleted = await client.delete(f"{SESSIONS_PREFIX}/{session_id}")
    assert deleted.status_code in (200, 204)
    assert await r.exists(meta_key) == 0
    assert await r.exists(items_key) == 0

    after_delete = await client.get(f"{SESSIONS_PREFIX}/{session_id}")
    assert after_delete.status_code == 404


@pytest.mark.asyncio
async def test_concurrent_delete_does_not_resurrect_session(
    api_client: tuple[AsyncClient, redis.Redis],
) -> None:
    client, r = api_client

    created = await client.post(SESSIONS_PREFIX)
    assert created.status_code == 201
    session_id = created.json()["session_id"]

    payload = {
        "route_id": "WAW-POZ",
        "distance_km": 310,
        "base_duration_min": 195,
        "departure_at": "2026-12-28T08:00:00+01:00",
        "vehicle_type": "truck",
    }

    post_task = client.post(f"{SESSIONS_PREFIX}/{session_id}/predictions", json=payload)
    delete_task = client.delete(f"{SESSIONS_PREFIX}/{session_id}")
    responses = await asyncio.gather(post_task, delete_task)
    statuses = {resp.status_code for resp in responses}

    assert statuses.issubset({200, 204, 404})
    assert await r.exists(f"session:{session_id}:meta") == 0