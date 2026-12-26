from dataclasses import dataclass
from .enums import VehicleType, ProviderType


@dataclass(frozen=True)
class ForecastInput:
    route_id: str
    distance_km: int
    base_duration_min: int
    departure_at: str
    vehicle_type: VehicleType


@dataclass(frozen=True)
class ForecastResult:
    duration_min: int
    arrival_at: str
    provider: ProviderType
    model_version: str
    cache_hit: bool
    fallback_used: bool