from logistics_app_lesik.forecasting.service import ForecastService


class ForecastServiceFactory:
    @staticmethod
    def build_forecast_service() -> ForecastService:
        