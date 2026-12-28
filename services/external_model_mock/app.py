import asyncio
import os
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from logistics_app_lesik.domain.enums import VehicleType

app = FastAPI(title="External ETA Mock")

MODEL_VERSION = os.getenv("MOCK_MODEL_VERSION", "external-v1")

BASE_SPEED = 25

class FaultConfig(BaseModel):
    delay_sec: float = Field(default=0.0, ge=0.0, le=30.0)
    status_code: int = Field(default=503, ge=500, le=599)
    fail_every_n: int = Field(default=3, ge=0)


class EtaRequest(BaseModel):
    distance_m: float = Field(gt=0)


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

    simulated_status_code = fault.status_code

    if fault.fail_every_n > 0 and state["request_count"] % fault.fail_every_n == 0:
        raise HTTPException(status_code=simulated_status_code, detail="Periodic simulated failure")

    duration_sec = max(1, round(payload.distance_m / 25))

    return EtaResponse(duration_sec=duration_sec, model_version=MODEL_VERSION)