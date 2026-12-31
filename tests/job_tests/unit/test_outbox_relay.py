"""Unit-тесты OutboxRelay: досылка порций при недоступности брокера."""

import pytest

from logistics_app_lesik.domain.job_models import PendingChunk


class FakeRepository:
    def __init__(self, pending: list[PendingChunk]) -> None:
        self._pending = list(pending)
        self.marked: list[str] = []
        self.requested_limit: int | None = None

    async def pending_chunks(self, limit: int) -> list[PendingChunk]:
        self.requested_limit = limit
        return list(self._pending)

    async def mark_chunks_published(self, outbox_ids) -> None:
        self.marked.extend(outbox_ids)


class FakePublisher:
    def __init__(self, fail_on: set[str] | None = None) -> None:
        self.fail_on = fail_on or set()
        self.published: list[dict] = []

    async def publish_chunk(self, payload: dict) -> None:
        if payload["job_id"] in self.fail_on:
            raise ConnectionError("broker unavailable")
        self.published.append(payload)

    async def publish_dead_letter(self, payload: dict) -> None:
        raise AssertionError("relay must not publish to DLQ")


def make_relay(repository, publisher, batch_size=100):
    from logistics_app_lesik.jobs.app.producer import OutboxRelay

    return OutboxRelay(
        repository=repository,
        publisher=publisher,
        poll_interval_sec=60.0,
        batch_size=batch_size,
    )


def pending(outbox_id: str, job_id: str) -> PendingChunk:
    return PendingChunk(outbox_id=outbox_id, payload={"job_id": job_id, "chunk_index": 0})


@pytest.mark.asyncio
async def test_republish_publishes_pending_and_marks_published():
    repository = FakeRepository([pending("o-1", "job-1"), pending("o-2", "job-1")])
    publisher = FakePublisher()
    relay = make_relay(repository, publisher)

    count = await relay.republish_pending()

    assert count == 2
    assert [p["job_id"] for p in publisher.published] == ["job-1", "job-1"]
    assert repository.marked == ["o-1", "o-2"]


@pytest.mark.asyncio
async def test_republish_without_pending_is_noop():
    repository = FakeRepository([])
    publisher = FakePublisher()
    relay = make_relay(repository, publisher)

    count = await relay.republish_pending()

    assert count == 0
    assert publisher.published == []
    assert repository.marked == []


@pytest.mark.asyncio
async def test_republish_requests_batch_size_limit():
    repository = FakeRepository([pending("o-1", "job-1")])
    relay = make_relay(repository, FakePublisher(), batch_size=42)

    await relay.republish_pending()

    assert repository.requested_limit == 42


@pytest.mark.asyncio
async def test_publish_failure_keeps_remaining_chunks_pending():
    # Публикация падает на второй записи: первая помечена, вторая
    # останется в Outbox до следующего прохода релея.
    repository = FakeRepository(
        [pending("o-1", "job-1"), pending("o-2", "job-2")]
    )
    publisher = FakePublisher(fail_on={"job-2"})
    relay = make_relay(repository, publisher)

    with pytest.raises(ConnectionError):
        await relay.republish_pending()

    assert repository.marked == ["o-1"]
    assert [p["job_id"] for p in publisher.published] == ["job-1"]
