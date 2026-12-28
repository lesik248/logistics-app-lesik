# forecasting/service.py
from dataclasses import replace
from datetime import datetime
import logging
import math
from typing import Any, Protocol

from logistics_app_lesik.domain.models import ForecastInput, ForecastResult
from logistics_app_lesik.storage.redis_cache import ForecastCache, build_eta_cache_key

logger = logging.getLogger(__name__)


class ProviderError(Exception):
    def __init__(self, reason: str, *, cause: Exception | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.__cause__ = cause


class ProviderRequestError(Exception):
    def __init__(self, reason: str, *, cause: Exception | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.__cause__ = cause


class ModelProvider(Protocol):
    provider_name: str
    model_version: str

    async def predict(self, payload: ForecastInput) -> ForecastResult: ...


class ForecastService:
    def __init__(
        self,
        primary_provider: ModelProvider,
        fallback_provider: ModelProvider,
        cache: ForecastCache,
    ) -> None:
        self.primary_provider = primary_provider
        self.fallback_provider = fallback_provider
        self.cache = cache

    @staticmethod
    def _validate(payload: ForecastInput) -> None:
        if not payload.route_id.strip():
            raise ValueError("route_id must not be empty")
        if not payload.vehicle_type.strip():
            raise ValueError("vehicle_type must not be empty")
        if not math.isfinite(payload.distance_km) or payload.distance_km <= 0:
            raise ValueError("distance_km must be a positive finite number")
        if not math.isfinite(payload.base_duration_min) or payload.base_duration_min <= 0:
            raise ValueError("base_duration_min must be a positive finite number")

        dt: datetime = payload.departure_at
        if dt.tzinfo is None or dt.utcoffset() is None:
            raise ValueError("departure_at must be timezone-aware")

    async def predict(self, payload: ForecastInput) -> ForecastResult:
        self._validate(payload)

        cache_key = build_eta_cache_key(
            provider=self.primary_provider.provider_name,
            model_version=self.primary_provider.model_version,
            payload=payload,
        )

        cached = await self.cache.get(cache_key)
        if cached is not None:
            return ForecastResult(
                duration_min=cached["duration_min"],
                arrival_at=datetime.fromisoformat(cached["eta_at"]),
                provider=cached["provider"],
                model_version=cached["model_version"],
                cache_hit=True,
                fallback_used=False,
            )

        try:
            result = await self.primary_provider.predict(payload)
        except ProviderError as exc:
            logger.warning(
                "forecast_fallback",
                extra={"route_id": payload.route_id, "reason": exc.reason},
            )
            fallback_result = await self.fallback_provider.predict(payload)
            return replace(
                fallback_result,
                cache_hit=False,
                fallback_used=True,
                fallback_reason=exc.reason,
            )

        await self.cache.set(
            cache_key,
            {
                "duration_min": result.duration_min,
                "eta_at": result.arrival_at.isoformat(),
                "provider": result.provider,
                "model_version": result.model_version,
            },
        )
        return replace(result, cache_hit=False, fallback_used=False)
