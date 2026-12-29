from httpx import ASGITransport, AsyncClient
import pytest

from logistics_app_lesik.api.dependencies import get_session_facade
from logistics_app_lesik.facades.session_forecast import SessionNotFoundError
from logistics_app_lesik.main import app


class FakeFacade:
    async def create_session(self) -> str:
        return "session-123"

    async def get_history(self, session_id: str):
        if session_id != "session-123":
            raise SessionNotFoundError(session_id)
        return []

    async def delete_session(self, session_id: str) -> None:
        if session_id != "session-123":
            raise SessionNotFoundError(session_id)


@pytest.mark.asyncio
async def test_session_lifecycle_endpoints():
    app.dependency_overrides[get_session_facade] = lambda: FakeFacade()
    try:
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            created = await client.post("/sessions")
            assert created.status_code == 201
            assert created.json() == {"session_id": "session-123"}

            missing = await client.get("/sessions/unknown")
            assert missing.status_code == 404

            deleted = await client.delete("/sessions/session-123")
            assert deleted.status_code == 204
    finally:
        app.dependency_overrides.clear()

class SpyFacade:
    def __init__(self) -> None:
        self.predict_called = False

    async def predict_for_session(self, session_id, payload, request_id=None):
        self.predict_called = True
        raise AssertionError("Facade must not be called on invalid payload")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        # Неположительная дистанция
        {
            "route_id": "WAW-POZ",
            "distance_km": 0,
            "base_duration_min": 195,
            "departure_at": "2026-12-28T08:00:00+01:00",
            "vehicle_type": "truck",
        },
        # Неположительная базовая длительность
        {
            "route_id": "WAW-POZ",
            "distance_km": 310,
            "base_duration_min": -10,
            "departure_at": "2026-12-28T08:00:00+01:00",
            "vehicle_type": "truck",
        },
        # Naive datetime (без часового пояса)
        {
            "route_id": "WAW-POZ",
            "distance_km": 310,
            "base_duration_min": 195,
            "departure_at": "2026-12-28T08:00:00",
            "vehicle_type": "truck",
        },
        # Пустой route_id
        {
            "route_id": "",
            "distance_km": 310,
            "base_duration_min": 195,
            "departure_at": "2026-12-28T08:00:00+01:00",
            "vehicle_type": "truck",
        },
    ],
)
async def test_prediction_invalid_payload_returns_422_without_calling_facade(payload):
    spy = SpyFacade()
    app.dependency_overrides[get_session_facade] = lambda: spy
    try:
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            response = await client.post(
                "/sessions/session-123/predictions",
                json=payload,
            )
        assert response.status_code == 422
        assert spy.predict_called is False
    finally:
        app.dependency_overrides.clear()