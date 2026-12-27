# storage/redis_cache.py
from datetime import timezone
import hashlib
import json
from typing import Any, Protocol
import redis.asyncio as redis
from logistics_app_lesik.domain.models import ForecastInput


class ForecastCache(Protocol):
    async def get(self, key: str) -> dict[str, Any] | None: ...
    async def set(self, key: str, value: dict[str, Any], *, ttl_sec: int | None = None) -> None: ...


def build_eta_cache_key(
    *,
    provider: str,
    model_version: str,
    payload: ForecastInput,
) -> str:
    departure_utc = payload.departure_at.astimezone(timezone.utc).isoformat()
    canonical = {
        "route_id": payload.route_id.strip(),
        "distance_km": round(payload.distance_km, 3),
        "base_duration_min": round(payload.base_duration_min, 3),
        "departure_at": departure_utc,
        "vehicle_type": payload.vehicle_type.strip(),
    }
    digest = hashlib.sha256(
        json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return f"eta:{provider}:{model_version}:{digest}"


class RedisForecastCache:
    def __init__(self, client: redis.Redis, ttl_sec: int = 300) -> None:
        self._client = client
        self._ttl_sec = ttl_sec

    async def get(self, key: str) -> dict[str, Any] | None:
        raw = await self._client.get(key)
        if raw is None:
            return None
        return json.loads(raw)

    async def set(
        self,
        key: str,
        value: dict[str, Any],
        *,
        ttl_sec: int | None = None,
    ) -> None:
        effective_ttl = self._ttl_sec if ttl_sec is None else ttl_sec
        payload = json.dumps(value, ensure_ascii=False)
        await self._client.set(key, payload, ex=effective_ttl)
