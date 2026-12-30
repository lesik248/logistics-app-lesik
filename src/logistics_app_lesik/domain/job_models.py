from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any

from logistics_app_lesik.domain.enums import VehicleType
from logistics_app_lesik.domain.models import ForecastInput, ForecastResult


class JobStatus(StrEnum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    PARTIAL = "PARTIAL"
    FAILED = "FAILED"


FINAL_STATUSES = frozenset({JobStatus.COMPLETED, JobStatus.PARTIAL, JobStatus.FAILED})

VALIDATION_ERROR_CODE = "VALIDATION_ERROR"
PROCESSING_FAILED_CODE = "PROCESSING_FAILED"


def clip_reason(text: str, limit: int = 200) -> str:
    """Короткая причина ошибки для итогового CSV."""
    return text[:limit].strip()


@dataclass(frozen=True)
class RawJobRow:
    """Строка CSV в исходном виде: значения не валидируются и сохраняются как есть."""

    row_number: int
    trip_id: str
    route_id: str
    distance_km: str
    base_duration_min: str
    departure_at: str
    vehicle_type: str

    def to_payload(self) -> dict[str, Any]:
        return {
            "row_number": self.row_number,
            "trip_id": self.trip_id,
            "route_id": self.route_id,
            "distance_km": self.distance_km,
            "base_duration_min": self.base_duration_min,
            "departure_at": self.departure_at,
            "vehicle_type": self.vehicle_type,
        }

    @classmethod
    def from_payload(cls, data: dict[str, Any]) -> "RawJobRow":
        return cls(
            row_number=int(data["row_number"]),
            trip_id=str(data["trip_id"]),
            route_id=str(data["route_id"]),
            distance_km=str(data["distance_km"]),
            base_duration_min=str(data["base_duration_min"]),
            departure_at=str(data["departure_at"]),
            vehicle_type=str(data["vehicle_type"]),
        )

    def to_forecast_input(self) -> ForecastInput:
        """Пробует привести сырые значения к ForecastInput; ValueError при некорректной строке."""
        return ForecastInput(
            route_id=self.route_id,
            distance_km=int(self.distance_km),
            base_duration_min=int(self.base_duration_min),
            departure_at=datetime.fromisoformat(self.departure_at),
            vehicle_type=VehicleType(self.vehicle_type),
        )


@dataclass(frozen=True)
class ChunkMessage:
    """Порция строк задания, публикуемая в очередь и в таблицу Outbox."""

    job_id: str
    chunk_index: int
    rows: Sequence[RawJobRow]

    def to_payload(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "chunk_index": self.chunk_index,
            "rows": [row.to_payload() for row in self.rows],
        }

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> "ChunkMessage":
        return cls(
            job_id=str(payload["job_id"]),
            chunk_index=int(payload["chunk_index"]),
            rows=[RawJobRow.from_payload(row) for row in payload["rows"]],
        )


@dataclass(frozen=True)
class RowOutcome:
    """Итог обработки одной строки: расчёт либо код и причина ошибки."""

    job_id: str
    row_number: int
    trip_id: str
    is_ok: bool
    duration_min: int | None = None
    arrival_at: str | None = None
    provider: str | None = None
    model_version: str | None = None
    error_code: str | None = None
    error_reason: str | None = None

    @classmethod
    def success(cls, *, job_id: str, row: RawJobRow, result: ForecastResult) -> "RowOutcome":
        return cls(
            job_id=job_id,
            row_number=row.row_number,
            trip_id=row.trip_id,
            is_ok=True,
            duration_min=result.duration_min,
            arrival_at=result.arrival_at.isoformat(),
            provider=str(result.provider),
            model_version=result.model_version,
        )

    @classmethod
    def failure(cls, *, job_id: str, row: RawJobRow, error_code: str, error_reason: str) -> "RowOutcome":
        return cls(
            job_id=job_id,
            row_number=row.row_number,
            trip_id=row.trip_id,
            is_ok=False,
            error_code=error_code,
            error_reason=error_reason,
        )


@dataclass(frozen=True)
class JobSnapshot:
    """Состояние задания с прогрессом для GET /jobs/{id}."""

    job_id: str
    status: JobStatus
    total_rows: int
    succeeded_rows: int
    failed_rows: int

    @property
    def is_final(self) -> bool:
        return self.status in FINAL_STATUSES


@dataclass(frozen=True)
class ExistingJob:
    """Задание, найденное по Idempotency-Key при повторной отправке."""

    job_id: str
    content_hash: str
    status: JobStatus


@dataclass(frozen=True)
class PendingChunk:
    """Запись Outbox, ожидающая отправки в брокер."""

    outbox_id: str
    payload: dict[str, Any]
