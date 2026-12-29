from dataclasses import dataclass
from .enums import VehicleType, ProviderType
from datetime import datetime

@dataclass(frozen=True)
class ForecastInput:
    route_id: str
    distance_km: int
    base_duration_min: int
    departure_at: datetime
    vehicle_type: VehicleType


@dataclass(frozen=True)
class ForecastResult:
    duration_min: int
    arrival_at: datetime
    provider: str
    model_version: str
    cache_hit: bool = False
    fallback_used: bool = False
    fallback_reason: str | None = None
    
@dataclass(frozen=True)
class SessionHistoryPiece:
    input: dict
    result: ForecastResult