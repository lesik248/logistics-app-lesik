from datetime import datetime, timezone
import pytest

from logistics_app_lesik.domain.enums import ProviderType, VehicleType
from logistics_app_lesik.domain.models import ForecastInput, ForecastResult
from logistics_app_lesik.forecasting.service import ProviderError


class FakeCache:
    def __init__(self) -> None:
        self.data: dict[str, dict] = {}
        self.calls = 0

    async def get(self, key: str):
        self.calls += 1
        return self.data.get(key)

    async def set(self, key: str, value: dict, *, ttl_sec: int | None = None) -> None:
        self.calls += 1
        self.data[key] = value


class FailingProvider:
    provider_name = ProviderType.EXTERNAL
    model_version = "external-v1"
    
    async def predict(self, payload: ForecastInput) -> ForecastResult:
        raise ProviderError("503 Service Unavailable")


class LocalProvider:
    provider_name = ProviderType.LOCAL
    model_version = "local-v1"
    
    async def predict(self, payload: ForecastInput) -> ForecastResult:
        return ForecastResult(
            duration_min=payload.base_duration_min + 10,
            arrival_at=payload.departure_at,
            provider="local",
            model_version="local-v1",
            cache_hit=False,
            fallback_used=False,
            fallback_reason=None,
        )


@pytest.mark.asyncio
async def test_fallback_does_not_poison_primary_cache(make_forecast_service):
    cache = FakeCache()
    service = make_forecast_service(
        primary=FailingProvider(),
        fallback=LocalProvider(),
        cache=cache,
    )
    payload = ForecastInput(
        route_id="WAW-POZ",
        distance_km=310,
        base_duration_min=195,
        departure_at=datetime(2026, 12, 28, 8, 0, tzinfo=timezone.utc),
        vehicle_type=VehicleType.TRUCK,
    )

    result = await service.predict(payload)

    assert result.fallback_used is True
    assert result.cache_hit is False
    assert not any(k.startswith("eta:external:") for k in cache.data)

class RecordingProvider:
    provider_name = "external"
    model_version = "external-v1"

    def __init__(self) -> None:
        self.calls = 0

    async def predict(self, payload: ForecastInput):
        self.calls += 1
        raise AssertionError("Provider must not be called on invalid input")


@pytest.mark.asyncio
async def test_forecast_service_rejects_naive_departure_at(make_forecast_service):
    cache = FakeCache()
    primary = RecordingProvider()
    fallback = RecordingProvider()
    service = make_forecast_service(primary=primary, fallback=fallback, cache=cache)

    invalid_payload = ForecastInput(
        route_id="WAW-POZ",
        distance_km=310,
        base_duration_min=195,
        departure_at=datetime(2026, 12, 28, 8, 0),  # без tzinfo
        vehicle_type=VehicleType.TRUCK,
    )

    with pytest.raises(ValueError):
        await service.predict(invalid_payload)

    assert cache.calls == 0
    assert primary.calls == 0
    assert fallback.calls == 0