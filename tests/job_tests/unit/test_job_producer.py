"""Unit-тесты JobProducer: чанкование, идемпотентность и публикация через Outbox."""

from typing import Any

import pytest

from logistics_app_lesik.domain.job_exceptions import (
    IdempotencyKeyTakenError,
    JobConflictError,
)
from logistics_app_lesik.domain.job_models import (
    ChunkMessage,
    ExistingJob,
    JobStatus,
    RawJobRow,
)
from logistics_app_lesik.jobs.app.producer import JobProducer, _content_hash

VALID_HEADER = "trip_id,route_id,distance_km,base_duration_min,departure_at,vehicle_type"


def make_row(row_number: int) -> RawJobRow:
    return RawJobRow(
        row_number=row_number,
        trip_id=f"T-{row_number}",
        route_id="WAW-POZ",
        distance_km="310",
        base_duration_min="195",
        departure_at="2026-12-28T08:00:00+01:00",
        vehicle_type="truck",
    )


def build_csv(row_count: int) -> bytes:
    lines = [VALID_HEADER]
    lines += [
        f"T-{i},WAW-POZ,310,195,2026-12-28T08:00:00+01:00,truck"
        for i in range(1, row_count + 1)
    ]
    return "\r\n".join(lines).encode("utf-8")


class FakeJobRepository:
    """Хранилище-двойник: запоминает созданное задание и управляет гонками."""

    def __init__(
        self,
        existing: ExistingJob | None = None,
        existing_key: str = "key-1",
    ) -> None:
        self.existing = existing
        self.existing_key = existing_key
        self.created: dict[str, Any] | None = None
        self.published_outbox_ids: list[str] = []
        self.create_side_effect: Exception | None = None

    async def find_by_idempotency_key(self, idempotency_key: str) -> ExistingJob | None:
        if idempotency_key == self.existing_key:
            return self.existing
        return None

    async def create_job(
        self,
        *,
        job_id: str,
        idempotency_key: str,
        content_hash: str,
        rows,
        chunks,
    ) -> list[str]:
        if self.create_side_effect is not None:
            raise self.create_side_effect
        self.created = {
            "job_id": job_id,
            "idempotency_key": idempotency_key,
            "content_hash": content_hash,
            "rows": list(rows),
            "chunks": list(chunks),
        }
        return [f"outbox-{chunk.chunk_index}" for chunk in chunks]

    async def mark_chunks_published(self, outbox_ids) -> None:
        self.published_outbox_ids.extend(outbox_ids)


class FakePublisher:
    """Издатель-двойник: публикует в память, умеет «ломаться» на заданных порциях."""

    def __init__(self, fail_on_chunks: set[int] | None = None, fail_all: bool = False) -> None:
        self.fail_on_chunks = fail_on_chunks or set()
        self.fail_all = fail_all
        self.published: list[dict] = []

    async def publish_chunk(self, payload: dict) -> None:
        if self.fail_all or payload["chunk_index"] in self.fail_on_chunks:
            raise ConnectionError("broker unavailable")
        self.published.append(payload)

    async def publish_dead_letter(self, payload: dict) -> None:
        raise AssertionError("producer must not publish to DLQ")


def make_producer(
    repository: FakeJobRepository,
    publisher: FakePublisher,
    *,
    chunk_size: int = 100,
) -> JobProducer:
    from logistics_app_lesik.jobs.app.parser import CsvJobParser

    return JobProducer(
        parser=CsvJobParser(max_rows=10_000),
        repository=repository,
        publisher=publisher,
        chunk_size=chunk_size,
    )


class TestChunkSplitting:
    @pytest.mark.parametrize(
        ("row_count", "chunk_size", "expected_sizes"),
        [
            # Меньше одной порции — одна порция
            (1, 100, [1]),
            (99, 100, [99]),
            # Ровно одна порция
            (100, 100, [100]),
            # Больше порции: 100/100/50
            (250, 100, [100, 100, 50]),
            # Несколько полных порций
            (300, 100, [100, 100, 100]),
            # Хвост из одной строки
            (301, 100, [100, 100, 100, 1]),
        ],
    )
    @pytest.mark.asyncio
    async def test_rows_split_by_chunk_size(
        self, row_count: int, chunk_size: int, expected_sizes: list[int]
    ):
        repository = FakeJobRepository()
        producer = make_producer(repository, FakePublisher(), chunk_size=chunk_size)

        job_id, status = await producer.submit(
            idempotency_key="key-1", csv_bytes=build_csv(row_count)
        )

        assert status is JobStatus.QUEUED
        chunks: list[ChunkMessage] = repository.created["chunks"]
        assert [len(chunk.rows) for chunk in chunks] == expected_sizes
        assert [chunk.chunk_index for chunk in chunks] == list(range(len(expected_sizes)))

    @pytest.mark.asyncio
    async def test_chunks_preserve_row_order_without_gaps(self):
        repository = FakeJobRepository()
        producer = make_producer(repository, FakePublisher(), chunk_size=2)

        await producer.submit(idempotency_key="key-1", csv_bytes=build_csv(5))

        chunks: list[ChunkMessage] = repository.created["chunks"]
        numbers = [row.row_number for chunk in chunks for row in chunk.rows]
        assert numbers == [1, 2, 3, 4, 5]

    @pytest.mark.asyncio
    async def test_all_chunks_reference_same_job(self):
        repository = FakeJobRepository()
        producer = make_producer(repository, FakePublisher(), chunk_size=2)

        job_id, _ = await producer.submit(
            idempotency_key="key-1", csv_bytes=build_csv(5)
        )

        assert repository.created["job_id"] == job_id
        assert {chunk.job_id for chunk in repository.created["chunks"]} == {job_id}


class TestIdempotency:
    @pytest.mark.asyncio
    async def test_same_key_and_same_file_replays_existing_job(self):
        csv_bytes = build_csv(2)
        existing = ExistingJob(
            job_id="job-existing",
            content_hash=_content_hash(csv_bytes),
            status=JobStatus.COMPLETED,
        )
        repository = FakeJobRepository(existing=existing)
        producer = make_producer(repository, FakePublisher())

        job_id, status = await producer.submit(idempotency_key="key-1", csv_bytes=csv_bytes)

        assert job_id == "job-existing"
        assert status is JobStatus.COMPLETED
        assert repository.created is None  # новое задание не создаётся

    @pytest.mark.asyncio
    async def test_same_key_and_different_file_conflicts(self):
        existing = ExistingJob(
            job_id="job-existing",
            content_hash="hash-of-other-file",
            status=JobStatus.QUEUED,
        )
        repository = FakeJobRepository(existing=existing)
        producer = make_producer(repository, FakePublisher())

        with pytest.raises(JobConflictError):
            await producer.submit(
                idempotency_key="key-1", csv_bytes=build_csv(2)
            )

    @pytest.mark.asyncio
    async def test_same_file_with_new_key_creates_new_job(self):
        csv_bytes = build_csv(2)
        existing = ExistingJob(
            job_id="job-existing",
            content_hash=_content_hash(csv_bytes),
            status=JobStatus.COMPLETED,
        )
        repository = FakeJobRepository(existing=existing)
        publisher = FakePublisher()
        producer = make_producer(repository, publisher)

        job_id, status = await producer.submit(idempotency_key="key-2", csv_bytes=csv_bytes)

        assert job_id != "job-existing"
        assert status is JobStatus.QUEUED
        assert repository.created is not None
        assert publisher.published  # порции нового задания публикуются

    @pytest.mark.asyncio
    async def test_concurrent_create_replays_winner_job(self):
        csv_bytes = build_csv(2)
        existing = ExistingJob(
            job_id="job-winner",
            content_hash=_content_hash(csv_bytes),
            status=JobStatus.QUEUED,
        )
        repository = FakeJobRepository(existing=existing)
        repository.create_side_effect = IdempotencyKeyTakenError("race")
        producer = make_producer(repository, FakePublisher())

        job_id, _ = await producer.submit(idempotency_key="key-1", csv_bytes=csv_bytes)

        assert job_id == "job-winner"

    @pytest.mark.asyncio
    async def test_concurrent_create_without_existing_reraises(self):
        repository = FakeJobRepository()
        repository.create_side_effect = IdempotencyKeyTakenError("race")
        producer = make_producer(repository, FakePublisher())

        with pytest.raises(IdempotencyKeyTakenError):
            await producer.submit(idempotency_key="key-1", csv_bytes=build_csv(2))


class TestPublishing:
    @pytest.mark.asyncio
    async def test_submit_publishes_all_chunks_and_marks_outbox(self):
        repository = FakeJobRepository()
        publisher = FakePublisher()
        producer = make_producer(repository, publisher, chunk_size=2)

        await producer.submit(idempotency_key="key-1", csv_bytes=build_csv(5))

        assert len(publisher.published) == 3
        assert repository.published_outbox_ids == [
            "outbox-0",
            "outbox-1",
            "outbox-2",
        ]

    @pytest.mark.asyncio
    async def test_broker_failure_still_accepts_job_and_defers_to_outbox(self):
        # Брокер недоступен: задание принято (QUEUED), порции остаются в Outbox.
        repository = FakeJobRepository()
        publisher = FakePublisher(fail_all=True)
        producer = make_producer(repository, publisher, chunk_size=2)

        job_id, status = await producer.submit(
            idempotency_key="key-1", csv_bytes=build_csv(5)
        )

        assert status is JobStatus.QUEUED
        assert repository.created is not None
        assert publisher.published == []
        assert repository.published_outbox_ids == []

    @pytest.mark.asyncio
    async def test_broker_failure_midway_keeps_published_prefix(self):
        # Первая порция ушла, вторая нет: опубликованные не отправятся повторно,
        # непубликованные останутся в Outbox для релея.
        repository = FakeJobRepository()
        publisher = FakePublisher(fail_on_chunks={1})
        producer = make_producer(repository, publisher, chunk_size=2)

        await producer.submit(idempotency_key="key-1", csv_bytes=build_csv(5))

        assert [payload["chunk_index"] for payload in publisher.published] == [0]
        assert repository.published_outbox_ids == ["outbox-0"]

    @pytest.mark.asyncio
    async def test_invalid_csv_rejected_before_job_created(self):
        repository = FakeJobRepository()
        publisher = FakePublisher()
        producer = make_producer(repository, publisher)

        from logistics_app_lesik.domain.job_exceptions import InvalidCsvError

        with pytest.raises(InvalidCsvError):
            await producer.submit(idempotency_key="key-1", csv_bytes=b"wrong header\n")

        assert repository.created is None
        assert publisher.published == []
