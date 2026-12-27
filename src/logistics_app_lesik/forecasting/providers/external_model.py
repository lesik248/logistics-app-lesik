from datetime import timedelta
import httpx

from logistics_app_lesik.domain.enums import ProviderType
from logistics_app_lesik.domain.models import ForecastInput, ForecastResult
from logistics_app_lesik.forecasting.service import ModelProvider, ProviderError

class ExternalModelAdapter(ModelProvider):
    provider_name = ProviderType.EXTERNAL

    def __init__(
        self, 
        client: httpx.AsyncClient,
        base_url: str, 
        model_version: str
    ) -> None:
        self._client = client
        self._base_url = base_url
        self.model_version = model_version

    async def predict(self, payload: ForecastInput) -> ForecastResult:
        if payload.departure_at.tzinfo is None or payload.departure_at.utcoffset() is None:
            raise ValueError("departure_at must be timezone-aware")
        
        match self.model_version:
            case _:
                url = f"{self._base_url.rstrip("/")}/v1/eta"
                body = {
                    "route_id": payload.route_id,
                    "distance_m": payload.distance_km * 1000.0,
                    "base_duration_min": payload.base_duration_min,
                    "departure_at": payload.departure_at.isoformat(),
                    "vehicle_type": payload.vehicle_type,
                }
                

        try:
            response = await self._client.post(
                url,
                json=body,
            )
            response.raise_for_status()
        except httpx.TimeoutException as exc:
            raise ProviderError("external_timeout", cause=exc) from exc
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code >= 500:
                raise ProviderError(
                    f"external_http_{exc.response.status_code}",
                    cause=exc,
                ) from exc
            raise
        except httpx.HTTPError as exc:
            raise ProviderError("external_network_error", cause=exc) from exc

        data = response.json()
        duration_min = int(data["duration_sec"] / 60)
        arrival_at = payload.departure_at + timedelta(minutes=duration_min)
        return ForecastResult(
            duration_min=duration_min,
            arrival_at=arrival_at,
            provider=self.provider_name,
            model_version=self.model_version,
        )