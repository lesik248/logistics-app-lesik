from dataclasses import dataclass
from datetime import timedelta

from logistics_app_lesik.domain.enums import ProviderType, VehicleType
from logistics_app_lesik.domain.models import ForecastInput, ForecastResult
from logistics_app_lesik.forecasting.service import ModelProvider


@dataclass(frozen=True)
class LocalModel:
    version: str = "local-v1"
    adjustments_min: dict[VehicleType, int] | None = None

    def __post_init__(self) -> None:
        if self.adjustments_min is None:
            object.__setattr__(
                self,
                "adjustments_min",
                {
                    VehicleType.TRUCK: 15,
                    VehicleType.VAN: 5,
                    VehicleType.CAR: 0,
                },
            )

    def predict_delta_min(self, *, vehicle_type: VehicleType, distance_km: int) -> int:
        if distance_km <= 0:
            raise ValueError("distance_km must be positive")
        assert self.adjustments_min is not None
        return self.adjustments_min[vehicle_type]


class LocalModelAdapter(ModelProvider):
    provider_name = ProviderType.LOCAL

    def __init__(self, model: LocalModel) -> None:
        self._model = model
        self.model_version = model.version

    async def predict(self, payload: ForecastInput) -> ForecastResult:
        if payload.departure_at.tzinfo is None or payload.departure_at.utcoffset() is None:
            raise ValueError("departure_at must be timezone-aware")

        delta_min = self._model.predict_delta_min(
            vehicle_type=payload.vehicle_type,
            distance_km=payload.distance_km,
        )

        duration_min = payload.base_duration_min + delta_min
        if duration_min <= 0:
            raise ValueError("duration_min must be positive")

        arrival_at = payload.departure_at + timedelta(minutes=duration_min)
        return ForecastResult(
            duration_min=duration_min,
            arrival_at=arrival_at,
            provider=self.provider_name,
            model_version=self.model_version,
        )
