import pytest

from logistics_app_lesik.forecasting.service import ForecastService


@pytest.fixture
def make_forecast_service():
    def _factory(*, primary, fallback, cache):
        return ForecastService(
            primary_provider=primary,
            fallback_provider=fallback,
            cache=cache,
        )

    return _factory