"""API-тесты роутера /jobs: приём CSV, идемпотентность, статусы и результат.
"""

import pytest
import pytest_asyncio
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from logistics_app_lesik.api.dependencies import get_jobs_service
from logistics_app_lesik.api.routers.jobs import MAX_CSV_BYTES, router
from logistics_app_lesik.domain.job_exceptions import (
    InvalidCsvError,
    JobConflictError,
    JobNotFoundError,
)
from logistics_app_lesik.domain.job_models import JobSnapshot, JobStatus

VALID_CSV = (
    "trip_id,route_id,distance_km,base_duration_min,departure_at,vehicle_type\r\n"
    "T-1,WAW-POZ,310,195,2026-12-28T08:00:00+01:00,truck\r\n"
).encode("utf-8")


class FakeJobsService:
    """Сервис-двойник: скриптованное поведение по заданию и ключу."""

    def __init__(self) -> None:
        self.submitted: list[dict] = []
        self.job_status: JobStatus = JobStatus.QUEUED
        self.snapshot: JobSnapshot | None = None
        self.result_csv: str | None = None
        self.submit_error: Exception | None = None
        self.replayed_job_id: str | None = None

    async def submit_job(self, *, idempotency_key: str, csv_bytes: bytes):
        self.submitted.append(
            {"idempotency_key": idempotency_key, "csv_bytes": csv_bytes}
        )
        if self.submit_error is not None:
            raise self.submit_error
        job_id = self.replayed_job_id or "job-123"
        return job_id, self.job_status

    async def get_job(self, job_id: str) -> JobSnapshot:
        if self.snapshot is None:
            raise JobNotFoundError(job_id)
        return self.snapshot

    async def render_result_csv(self, job_id: str) -> str:
        if self.snapshot is None:
            raise JobNotFoundError(job_id)
        if self.result_csv is None:
            raise JobConflictError("job result is not ready yet")
        return self.result_csv


@pytest.fixture
def service() -> FakeJobsService:
    return FakeJobsService()


@pytest_asyncio.fixture
async def client(service: FakeJobsService):
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_jobs_service] = lambda: service
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as http:
        yield http, service


def post_files(csv_bytes: bytes) -> dict:
    return {"file": ("routes.csv", csv_bytes, "text/csv")}


class TestCreateJob:
    @pytest.mark.asyncio
    async def test_valid_csv_accepted(self, client):
        http, service = client

        response = await http.post(
            "/jobs", files=post_files(VALID_CSV), headers={"Idempotency-Key": "key-1"}
        )

        assert response.status_code == 202
        body = response.json()
        assert body["job_id"] == "job-123"
        assert body["status"] == "QUEUED"

    @pytest.mark.asyncio
    async def test_service_receives_key_and_bytes(self, client):
        http, service = client

        await http.post(
            "/jobs", files=post_files(VALID_CSV), headers={"Idempotency-Key": "key-1"}
        )

        assert service.submitted == [
            {"idempotency_key": "key-1", "csv_bytes": VALID_CSV}
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("key", ["", "   ", "\t"])
    async def test_missing_or_blank_idempotency_key_rejected(self, client, key):
        # Пустой или пробельный ключ не доходит до сервиса: 422 без вызова submit.
        http, service = client

        response = await http.post(
            "/jobs", files=post_files(VALID_CSV), headers={"Idempotency-Key": key}
        )

        assert response.status_code == 422
        assert service.submitted == []

    @pytest.mark.asyncio
    async def test_absent_idempotency_key_rejected(self, client):
        http, service = client

        response = await http.post("/jobs", files=post_files(VALID_CSV))

        assert response.status_code == 422
        assert service.submitted == []

    @pytest.mark.asyncio
    async def test_too_long_idempotency_key_rejected(self, client):
        http, _ = client

        response = await http.post(
            "/jobs",
            files=post_files(VALID_CSV),
            headers={"Idempotency-Key": "k" * 256},
        )

        assert response.status_code == 422

    @pytest.mark.asyncio
    async def test_empty_file_rejected(self, client):
        http, _ = client

        response = await http.post(
            "/jobs", files=post_files(b""), headers={"Idempotency-Key": "key-1"}
        )

        assert response.status_code == 422
        assert response.json()["detail"] == "CSV file is empty"

    @pytest.mark.asyncio
    async def test_oversized_file_rejected(self, client):
        http, service = client
        oversized = b"a" * (MAX_CSV_BYTES + 1)

        response = await http.post(
            "/jobs", files=post_files(oversized), headers={"Idempotency-Key": "key-1"}
        )

        assert response.status_code == 413
        assert service.submitted == []

    @pytest.mark.asyncio
    async def test_invalid_csv_maps_to_422(self, client):
        http, service = client
        service.submit_error = InvalidCsvError("invalid CSV header: expected ...")

        response = await http.post(
            "/jobs",
            files=post_files(b"wrong,header\n"),
            headers={"Idempotency-Key": "key-1"},
        )

        assert response.status_code == 422
        assert response.json()["detail"] == "invalid CSV header: expected ..."

    @pytest.mark.asyncio
    async def test_same_key_different_file_maps_to_409(self, client):
        http, service = client
        service.submit_error = JobConflictError(
            "Idempotency-Key already used with a different CSV file"
        )

        response = await http.post(
            "/jobs", files=post_files(VALID_CSV), headers={"Idempotency-Key": "key-1"}
        )

        assert response.status_code == 409
        assert "different CSV file" in response.json()["detail"]

    @pytest.mark.asyncio
    async def test_idempotent_replay_returns_original_status(self, client):
        http, service = client
        service.replayed_job_id = "job-existing"
        service.job_status = JobStatus.COMPLETED

        response = await http.post(
            "/jobs", files=post_files(VALID_CSV), headers={"Idempotency-Key": "key-1"}
        )

        assert response.status_code == 202
        assert response.json() == {"job_id": "job-existing", "status": "COMPLETED"}


class TestGetJobStatus:
    @pytest.mark.asyncio
    async def test_status_returns_counts(self, client):
        http, service = client
        service.snapshot = JobSnapshot(
            job_id="job-123",
            status=JobStatus.PARTIAL,
            total_rows=10,
            succeeded_rows=7,
            failed_rows=3,
        )

        response = await http.get("/jobs/job-123")

        assert response.status_code == 200
        assert response.json() == {
            "job_id": "job-123",
            "status": "PARTIAL",
            "total_rows": 10,
            "succeeded_rows": 7,
            "failed_rows": 3,
        }

    @pytest.mark.asyncio
    async def test_unknown_job_returns_404(self, client):
        http, _ = client

        response = await http.get("/jobs/unknown-job")

        assert response.status_code == 404


class TestGetJobResult:
    @pytest.mark.asyncio
    async def test_result_before_completion_returns_409(self, client):
        # Запрет раннего скачивания результата.
        http, service = client
        service.snapshot = JobSnapshot(
            job_id="job-123", status=JobStatus.RUNNING,
            total_rows=3, succeeded_rows=1, failed_rows=0,
        )

        response = await http.get("/jobs/job-123/result")

        assert response.status_code == 409
        assert "not ready" in response.json()["detail"]

    @pytest.mark.asyncio
    async def test_unknown_job_returns_404(self, client):
        http, _ = client

        response = await http.get("/jobs/unknown-job/result")

        assert response.status_code == 404

    @pytest.mark.asyncio
    async def test_final_result_returns_csv_attachment(self, client):
        http, service = client
        service.snapshot = JobSnapshot(
            job_id="job-123", status=JobStatus.COMPLETED,
            total_rows=1, succeeded_rows=1, failed_rows=0,
        )
        service.result_csv = "trip_id,duration_min\nT-1,205\n"

        response = await http.get("/jobs/job-123/result")

        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/csv")
        assert response.headers["content-disposition"] == (
            'attachment; filename="job-job-123-result.csv"'
        )
        assert response.text == "trip_id,duration_min\nT-1,205\n"
