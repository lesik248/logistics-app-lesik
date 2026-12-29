from dataclasses import asdict
from datetime import datetime, timezone
import logging
from time import perf_counter
from typing import Any
from uuid import uuid4

from logistics_app_lesik.domain.enums import ProviderType
from logistics_app_lesik.domain.interfaces import SessionStore
from logistics_app_lesik.domain.models import ForecastInput, ForecastResult, SessionHistoryPiece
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


def _parse_provider(raw_provider: Any) -> ProviderType | str:
    if isinstance(raw_provider, ProviderType):
        return raw_provider
    try:
        return ProviderType(raw_provider)
    except ValueError:
        return str(raw_provider)


def history_piece_from_record(record: dict[str, Any]) -> SessionHistoryPiece:
    data = record.get("result", record)
    raw_arrival = data["arrival_at"]
    arrival_at = (
        raw_arrival
        if isinstance(raw_arrival, datetime)
        else datetime.fromisoformat(raw_arrival)
    )
    input = record.get("input", record)
    result = ForecastResult(
        duration_min=data["duration_min"],
        arrival_at=arrival_at,
        provider=_parse_provider(data["provider"]),
        model_version=str(data["model_version"]),
        cache_hit=bool(data.get("cache_hit", False)),
        fallback_used=bool(data.get("fallback_used", False)),
        fallback_reason=data.get("fallback_reason"),
    )
    return SessionHistoryPiece(
        result=result, 
        input=input
        )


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
        request_id: str
    ) -> ForecastResult:
        if not await self.session_store.exists(session_id):
            raise SessionNotFoundError(session_id)

        started = perf_counter()
        result = await self.forecast_service.predict(payload)
        elapsed_ms = round((perf_counter() - started) * 1000, 2)

        record = {
            "input": {
                "request_id": request_id,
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
                "request_id": request_id,
                "session_id": session_id,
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

    async def get_history(self, session_id: str) -> list[SessionHistoryPiece]:
        history = await self.session_store.get_history(session_id)
        if history is None:
            raise SessionNotFoundError(session_id)
        return [history_piece_from_record(item) for item in history]

    async def delete_session(self, session_id: str) -> None:
        deleted = await self.session_store.delete(session_id)
        if not deleted:
            raise SessionNotFoundError(session_id)