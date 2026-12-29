import httpx

from logistics_app_lesik.domain.enums import ProviderType
from logistics_app_lesik.forecasting.providers.external_model import ExternalModelAdapter
from logistics_app_lesik.forecasting.service import ForecastService
from logistics_app_lesik.config import Config
from logistics_app_lesik.storage.redis_cache import RedisForecastCache
from logistics_app_lesik.forecasting.providers.local_model import LocalModelAdapter, LocalModel

class ForecastServiceFactory:
    @staticmethod
    def build_forecast_service(
        settings: Config, 
        cache: RedisForecastCache,
        http_client: httpx.AsyncClient
    ) -> ForecastService:
        local_adapter = LocalModelAdapter(
            LocalModel(version=settings.local_model_version)
        )
        
        external_adapter: ExternalModelAdapter | None = None
        if settings.external_model_url:
            external_adapter = ExternalModelAdapter(
                client=http_client,
                base_url=settings.external_model_url,
                model_version=settings.external_model_version
            )
        
        fallback_provider = local_adapter
        if settings.primary_provider is ProviderType.EXTERNAL:
            if external_adapter is None:
                raise ValueError("external_model_url is required for external primary provider")
            primary_provider = external_adapter
            
        else:
            primary_provider = local_adapter

        return ForecastService(
            primary_provider=primary_provider,
            fallback_provider=fallback_provider,
            cache=cache,
        )