from datetime import datetime
from uuid import uuid4
from fastapi import APIRouter, Depends, HTTPException, Response, status
from pydantic import BaseModel, Field, field_validator

from logistics_app_lesik.api.dependencies import get_session_facade
from logistics_app_lesik.domain.enums import VehicleType
from logistics_app_lesik.domain.models import ForecastInput, ForecastResult
from logistics_app_lesik.facades.session_forecast import SessionFacade, SessionNotFoundError
from logistics_app_lesik.forecasting.service import ProviderRequestError

router = APIRouter(prefix="/sessions", tags=["sessions"])


class CreateSessionResponse(BaseModel):
    session_id: str


class SessionRequestModel(BaseModel):
    route_id: str = Field(examples=["WAW-POZ"], min_length=1)
    distance_km: int = Field(examples=[310], gt=0)
    base_duration_min: int = Field(examples=[195], gt=0)
    departure_at: datetime = Field(examples=["2026-12-28T08:00:00+01:00"])
    vehicle_type: VehicleType = Field(examples=["truck"])

    @field_validator("route_id")
    @classmethod
    def route_id_must_not_be_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("route_id must not be empty")
        return value

    def to_forecast_input(self) -> ForecastInput:
        if self.departure_at.tzinfo is None or self.departure_at.utcoffset() is None:
            raise ValueError("departure_at must be timezone-aware")
        return ForecastInput(
            route_id=self.route_id,
            distance_km=self.distance_km,
            base_duration_min=self.base_duration_min,
            departure_at=self.departure_at,
            vehicle_type=self.vehicle_type,
        )
    
class SessionResponseModel(BaseModel):
    duration_min: int
    arrival_at: str
    provider: str
    model_version: str
    cache_hit: bool
    fallback_used: bool
    fallback_reason: str | None = None
    
    @classmethod
    def from_forecast_result(cls, result: ForecastResult) -> "SessionResponseModel":
        arrival_at = (
            result.arrival_at.isoformat()
            if isinstance(result.arrival_at, datetime)
            else str(result.arrival_at)
        )
        provider = getattr(result.provider, "value", str(result.provider))
        return cls(
            duration_min=result.duration_min,
            arrival_at=arrival_at,
            provider=provider,
            model_version=result.model_version,
            cache_hit=result.cache_hit,
            fallback_used=result.fallback_used,
            fallback_reason=result.fallback_reason,
        )
        

class SessionHistoryResponse(BaseModel):
    input: dict
    result: SessionResponseModel
    

@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_session(
    facade: SessionFacade = Depends(get_session_facade),
) -> CreateSessionResponse:
    session_id = await facade.create_session()
    return CreateSessionResponse(session_id=session_id)

@router.post(path='/{session_id}/predictions')
async def get_prediction(
    session_id: str,
    payload: SessionRequestModel,
    facade: SessionFacade = Depends(get_session_facade),
) -> SessionResponseModel:
    try:
        forecast_input = payload.to_forecast_input()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    
    try:
        request_id = str(uuid4())
        result = await facade.predict_for_session(session_id, forecast_input, request_id)
    except SessionNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ProviderRequestError as exc:
        raise HTTPException(status_code=502, detail=exc.reason) from exc

    return SessionResponseModel.from_forecast_result(result)
    

@router.get(path='/{session_id}')
async def get_history(
    session_id: str, 
    facade: SessionFacade = Depends(get_session_facade)
) -> list[SessionHistoryResponse]:
    try:
        history = await facade.get_history(session_id)
    except SessionNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    
    response = []
    for item in history:
        response.append(
            SessionHistoryResponse(
                input=item.input,
                result=SessionResponseModel.from_forecast_result(item.result)
            )
        )

    return response

@router.delete(path='/{session_id}')
async def delete_session(
    session_id: str, 
    facade: SessionFacade = Depends(get_session_facade)
) -> Response:  
    try:
        await facade.delete_session(session_id)
    except SessionNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
        
    return Response(status_code=status.HTTP_204_NO_CONTENT)
