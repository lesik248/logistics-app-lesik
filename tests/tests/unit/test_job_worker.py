"""Unit-тесты JobWorker: ретраи, экспоненциальная задержка и DLQ."""

import asyncio
from typing import Any

import pytest

from logistics_app_lesik.domain.job_models import ChunkMessage, RawJobRow


def make_row(row_number: int = 1) -> RawJobRow:
    return RawJobRow(
        row_number=row_number,
        trip_id="T-1",
        route_id="WAW-POZ",
        distance_km="310",
        base_duration_min="195",
        departure_at="2026-12-28T08:00:00+01:00",
        vehicle_type="truck",
    )


def make_payload(chunk_index: int = 0) -> dict[str, Any]:
    chunk = ChunkMessage(job_id="job-1", chunk_index=chunk_index, rows=[make_row()])
    return chunk.to_payload()


class FlakyProcessor:
    """Процессор-двойник: падает первые `failures` раз, дальше успешен."""

    def __init__(self, failures: int = 0, exc: Exception | None = None) -> None:
        self.failures = failures
        self.exc = exc or RuntimeError("db down")
        self.process_calls = 0
        self.failed_chunks: list[tuple[ChunkMessage, str]] = []
        self.messages: list[ChunkMessage] = []

    async def process(self, message: ChunkMessage) -> None:
        self.messages.append(message)
        self.process_calls += 1
        if self.process_calls <= self.failures:
            raise self.exc

    async def fail_chunk(self, message: ChunkMessage, reason: str) -> None:
        self.failed_chunks.append((message, reason))


class SpyPublisher:
    def __init__(self) -> None:
        self.dead_letters: list[dict] = []
        self.chunk_payloads: list[dict] = []

    async def publish_chunk(self, payload: dict) -> None:
        self.chunk_payloads.append(payload)

    async def publish_dead_letter(self, payload: dict) -> None:
        self.dead_letters.append(payload)


def make_worker(processor, retries: int, base_delay: float = 0.001):
    from logistics_app_lesik.jobs.worker import JobWorker

    publisher = SpyPublisher()
    worker = JobWorker(
        consumer=_NullConsumer(),
        processor=processor,
        publisher=publisher,
        retries=retries,
        retry_base_delay_sec=base_delay,
    )
    return worker, publisher


class _NullConsumer:
    async def consume(self, handler) -> None:
        return None


class TestRetries:
    @pytest.mark.asyncio
    async def test_success_on_first_attempt_no_retry(self):
        processor = FlakyProcessor(failures=0)
        worker, publisher = make_worker(processor, retries=3)

        await worker._handle_message(make_payload())

        assert processor.process_calls == 1
        assert publisher.dead_letters == []
        assert processor.failed_chunks == []

    @pytest.mark.asyncio
    async def test_transient_failure_retried_until_success(self):
        processor = FlakyProcessor(failures=2)
        worker, publisher = make_worker(processor, retries=3)

        await worker._handle_message(make_payload())

        assert processor.process_calls == 3  # 1 попытка + 2 ретрая
        assert publisher.dead_letters == []
        assert processor.failed_chunks == []

    @pytest.mark.asyncio
    async def test_permanent_failure_exhausts_attempts_and_publishes_dlq(self):
        processor = FlakyProcessor(failures=99)
        worker, publisher = make_worker(processor, retries=2)

        payload = make_payload()
        await worker._handle_message(payload)

        # retries=2 → всего 3 попытки, затем DLQ и финализация порции.
        assert processor.process_calls == 3
        assert publisher.dead_letters == [payload]
        assert len(processor.failed_chunks) == 1
        message, reason = processor.failed_chunks[0]
        assert message.job_id == "job-1"
        assert "db down" in reason

    @pytest.mark.asyncio
    async def test_retry_delay_is_exponential(self):
        processor = FlakyProcessor(failures=2)
        worker, _ = make_worker(processor, retries=3, base_delay=0.5)

        delays: list[float] = []
        original_sleep = asyncio.sleep

        async def spy_sleep(delay: float) -> None:
            delays.append(delay)
            await original_sleep(0)

        asyncio.sleep = spy_sleep  # type: ignore[assignment]
        try:
            await worker._handle_message(make_payload())
        finally:
            asyncio.sleep = original_sleep  # type: ignore[assignment]

        # base * 2^0, base * 2^1
        assert delays == [0.5, 1.0]

    @pytest.mark.asyncio
    async def test_zero_retries_fails_immediately(self):
        processor = FlakyProcessor(failures=1)
        worker, publisher = make_worker(processor, retries=0)

        await worker._handle_message(make_payload())

        assert processor.process_calls == 1
        assert len(publisher.dead_letters) == 1


class TestRedelivery:
    @pytest.mark.asyncio
    async def test_duplicate_delivery_processes_message_again(self):
        # Повторная доставка порции проходит через воркер повторно;
        # идемпотентность обеспечивается хранилищем итогов (см. integration).
        processor = FlakyProcessor(failures=0)
        worker, _ = make_worker(processor, retries=3)

        payload = make_payload()
        await worker._handle_message(payload)
        await worker._handle_message(payload)

        assert processor.process_calls == 2
        assert processor.messages[0] == processor.messages[1]

    @pytest.mark.asyncio
    async def test_payload_converted_to_chunk_message(self):
        processor = FlakyProcessor(failures=0)
        worker, _ = make_worker(processor, retries=3)

        await worker._handle_message(make_payload(chunk_index=5))

        message = processor.messages[0]
        assert isinstance(message, ChunkMessage)
        assert message.job_id == "job-1"
        assert message.chunk_index == 5
        assert message.rows[0].trip_id == "T-1"
