from logistics_app_lesik.storage.redis_cache import RedisForecastCache

class ForecastAdapter:
    pass


class ForecastService:
    def __init__(
        self, 
        primary_provider: ForecastAdapter, 
        fallback_provider: ForecastAdapter, 
        cache: RedisForecastCache
    ):
        self.primary_provider = primary_provider
        self.fallback_provider = fallback_provider
        self.cache = cache
    
    def predict(self, payload: ForecastImput) -> ForecastResult:
        