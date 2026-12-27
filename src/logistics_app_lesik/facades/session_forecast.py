from dataclasses import asdict
from datetime import timezone
import logging
from time import perf_counter
from uuid import uuid4

from logistics_app_lesik.domain.interfaces import SessionStore
from logistics_app_lesik.domain.models import ForecastInput, ForecastResult
from logistics_app_lesik.forecasting.service import ForecastService

logger = logging.getLogger(__name__)


class FacadeError(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class SessionNotFoundError(FacadeError):
    def __init__(self, session_id: str) -> None:
        super().__init__(f"Session not found: {session_id}")
        self.session_id = session_id


class SessionFacade:
    def __init__(
        self,
        session_store: SessionStore,
        forecast_service: ForecastService,
    ) -> None:
        self.session_store = session_store
        self.forecast_service = forecast_service

    async def create_session(self) -> str:
        session_id = str(uuid4())
        await self.session_store.create(session_id)
        return session_id

    async def predict_for_session(
        self,
        session_id: str,
        payload: ForecastInput,
        request_id: str | None = None,
    ) -> ForecastResult:
        if not await self.session_store.exists(session_id):
            raise SessionNotFoundError(session_id)

        started = perf_counter()
        result = await self.forecast_service.predict(payload)
        elapsed_ms = round((perf_counter() - started) * 1000, 2)

        record = {
            "request_id": request_id,
            "input": {
                "route_id": payload.route_id,
                "distance_km": payload.distance_km,
                "base_duration_min": payload.base_duration_min,
                "departure_at": payload.departure_at.astimezone(timezone.utc).isoformat(),
                "vehicle_type": str(payload.vehicle_type),
            },
            "result": {
                **asdict(result),
                "arrival_at": result.arrival_at.isoformat(),
                "provider": str(result.provider),
            },
        }

        added = await self.session_store.append_prediction(session_id, record)
        if not added:
            raise SessionNotFoundError(session_id)

        logger.info(
            "session_prediction_completed",
            extra={
                "session_id": session_id,
                "request_id": request_id,
                "route_id": payload.route_id,
                "provider": str(result.provider),
                "model_version": result.model_version,
                "cache_hit": result.cache_hit,
                "fallback_used": result.fallback_used,
                "fallback_reason": result.fallback_reason,
                "elapsed_ms": elapsed_ms,
            },
        )
        return result

    async def get_history(self, session_id: str) -> list[dict]:
        history = await self.session_store.get_history(session_id)
        if history is None:
            raise SessionNotFoundError(session_id)
        return history

    async def delete_session(self, session_id: str) -> None:
        deleted = await self.session_store.delete(session_id)
        if not deleted:
            raise SessionNotFoundError(session_id)