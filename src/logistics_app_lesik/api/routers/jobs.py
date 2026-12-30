from __future__ import annotations

from typing import Annotated, Protocol

from fastapi import APIRouter, Depends, File, Header, HTTPException, Response, UploadFile, status
from pydantic import BaseModel, Field

from logistics_app_lesik.api.dependencies import get_jobs_service
from logistics_app_lesik.domain.job_exceptions import (
    InvalidCsvError,
    JobConflictError,
    JobNotFoundError,
)
from logistics_app_lesik.domain.job_models import JobSnapshot, JobStatus

router = APIRouter(prefix="/jobs", tags=["jobs"])

MAX_CSV_BYTES = 10 * 1024 * 1024


class JobAcceptedResponse(BaseModel):
    job_id: str
    status: JobStatus = JobStatus.QUEUED


class JobStatusResponse(BaseModel):
    job_id: str
    status: JobStatus
    total_rows: int = Field(ge=0)
    succeeded_rows: int = Field(ge=0)
    failed_rows: int = Field(ge=0)


class JobsService(Protocol):
    async def submit_job(
        self,
        *,
        idempotency_key: str,
        csv_bytes: bytes,
    ) -> tuple[str, JobStatus]: ...

    async def get_job(self, job_id: str) -> JobSnapshot: ...

    async def render_result_csv(self, job_id: str) -> str: ...


@router.post(
    "",
    response_model=JobAcceptedResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def create_job(
    file: UploadFile = File(...),
    idempotency_key: Annotated[
        str | None,
        Header(alias="Idempotency-Key", min_length=1, max_length=255),
    ] = None,
    service: JobsService = Depends(get_jobs_service),
) -> JobAcceptedResponse:
    if not idempotency_key or not idempotency_key.strip():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Idempotency-Key header is required",
        )

    csv_bytes = await file.read(MAX_CSV_BYTES + 1)
    if len(csv_bytes) > MAX_CSV_BYTES:
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail="CSV file exceeds maximum allowed size",
        )
    if not csv_bytes:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="CSV file is empty",
        )

    try:
        job_id, job_status = await service.submit_job(
            idempotency_key=idempotency_key.strip(),
            csv_bytes=csv_bytes,
        )
    except InvalidCsvError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=exc.detail,
        ) from exc
    except JobConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=exc.detail,
        ) from exc

    return JobAcceptedResponse(job_id=job_id, status=job_status)


@router.get("/{job_id}", response_model=JobStatusResponse)
async def get_job_status(
    job_id: str,
    service: JobsService = Depends(get_jobs_service),
) -> JobStatusResponse:
    try:
        snapshot = await service.get_job(job_id)
        return JobStatusResponse(
            job_id=snapshot.job_id,
            status=snapshot.status,
            total_rows=snapshot.total_rows,
            succeeded_rows=snapshot.succeeded_rows,
            failed_rows=snapshot.failed_rows,
        )
    except JobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc


@router.get("/{job_id}/result")
async def get_job_result(
    job_id: str,
    service: JobsService = Depends(get_jobs_service),
) -> Response:
    try:
        csv_content = await service.render_result_csv(job_id)
    except JobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    except JobConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=exc.detail,
        ) from exc

    return Response(
        content=csv_content,
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": f'attachment; filename="job-{job_id}-result.csv"',
        },
    )
