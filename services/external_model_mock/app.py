import asyncio
import os
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from enum import StrEnum

app = FastAPI(title="External ETA Mock")

MODEL_VERSION = os.getenv("MOCK_MODEL_VERSION", "external-v1")

class VehicleType(StrEnum):
    TRUCK = "truck"
    VAN = "van"
    CAR = "car"
    
VEHICLE_FACTORS: dict[VehicleType, float] = {
    VehicleType.TRUCK: 1.12,
    VehicleType.VAN: 1.04,
    VehicleType.CAR: 1.0,
}


class FaultConfig(BaseModel):
    delay_sec: float = Field(default=0.0, ge=0.0, le=30.0)
    status_code: int | None = Field(default=None, ge=500, le=599)
    fail_every_n: int = Field(default=0, ge=0)


class EtaRequest(BaseModel):
    route_id: str
    distance_m: float = Field(gt=0)
    base_duration_min: float = Field(gt=0)
    departure_at: str | None = None
    vehicle_type: VehicleType


class EtaResponse(BaseModel):
    duration_sec: int
    model_version: str


state = {
    "fault": FaultConfig(),
    "request_count": 0,
}


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/admin/fault")
async def set_fault(fault: FaultConfig) -> FaultConfig:
    state["fault"] = fault
    state["request_count"] = 0
    return fault


@app.post("/admin/reset")
async def reset_fault() -> dict[str, str]:
    state["fault"] = FaultConfig()
    state["request_count"] = 0
    return {"status": "reset"}


@app.post("/v1/eta", response_model=EtaResponse)
async def predict_eta(
    payload: EtaRequest
) -> EtaResponse:
    state["request_count"] += 1
    fault: FaultConfig = state["fault"]

    effective_delay = fault.delay_sec
    if effective_delay > 0:
        await asyncio.sleep(effective_delay)

    effective_status = fault.status_code
    if effective_status is not None:
        raise HTTPException(status_code=effective_status, detail="Simulated provider error")

    if fault.fail_every_n > 0 and state["request_count"] % fault.fail_every_n == 0:
        raise HTTPException(status_code=503, detail="Periodic simulated failure")

    factor = VEHICLE_FACTORS.get(payload.vehicle_type, 1.05)
    distance_km = payload.distance_m / 1000.0
    duration_min = payload.base_duration_min * factor + distance_km * 0.05
    duration_sec = max(1, round(duration_min * 60))

    return EtaResponse(duration_sec=duration_sec, model_version=MODEL_VERSION)