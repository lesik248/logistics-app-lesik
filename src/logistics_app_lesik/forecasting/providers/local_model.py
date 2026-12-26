from dataclasses import dataclass
from logistics_app_lesik.domain.enums import VehicleType
from logistics_app_lesik.forecasting.service import ModelProvider


class LocalModelAdapter(ModelProvider):
    pass

@dataclass(frozen=True)
class LocalModel:
    version: str = "local-v1"
    adjustments_min: dict[VehicleType, float] | None = None

    def __post_init__(self) -> None:
        if self.adjustments_min is None:
            object.__setattr__(
                self,
                "adjustments_min",
                {
                    VehicleType.TRUCK: 15.0,
                    VehicleType.VAN: 5.0,
                    VehicleType.CAR: 0.0,
                },
            )

    def predict_delta_min(self, *, vehicle_type: VehicleType, distance_km: float) -> float:
        if distance_km <= 0:
            raise ValueError("distance_km must be positive")
        assert self.adjustments_min is not None
        return self.adjustments_min[vehicle_type]