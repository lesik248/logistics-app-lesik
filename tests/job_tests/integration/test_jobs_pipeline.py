"""Интеграционные тесты конвейера заданий: CSV → продюсер → очередь → воркер → результат.

Склеивают реальные компоненты (парсер, продюсер, процессор, воркер, релей,
фасад) с in-memory двойниками PostgreSQL и RabbitMQ из conftest.
"""

from __future__ import annotations

import pytest

from jobs_doubles import (
    JobsPipeline,
    StubForecastService,
    csv_with_invalid_value_rows,
    fully_invalid_csv,
    valid_csv,
)
from logistics_app_lesik.domain.job_exceptions import (
    InvalidCsvError,
    JobConflictError,
)
from logistics_app_lesik.domain.job_models import JobStatus

RESULT_HEADER = (
    "trip_id,duration_min,arrival_at,provider,model_version,error_code,error_reason"
)


async def submit_and_process(pipeline: JobsPipeline, csv_bytes: bytes) -> str:
    """Отправляет CSV и прогоняет все опубликованные порции через воркера."""
    job_id, _ = await pipeline.producer.submit(
        idempotency_key="key-1", csv_bytes=csv_bytes
    )
    await pipeline.start_worker()
    await pipeline.deliver_published_chunks()
    return job_id


class TestValidCsv:
    @pytest.mark.asyncio
    async def test_fully_valid_csv_completes(self, pipeline: JobsPipeline):
        job_id = await submit_and_process(pipeline, valid_csv(3))

        snapshot = await pipeline.facade.get_job(job_id)
        assert snapshot.status is JobStatus.COMPLETED
        assert snapshot.total_rows == 3
        assert snapshot.succeeded_rows == 3
        assert snapshot.failed_rows == 0

        csv_content = await pipeline.facade.render_result_csv(job_id)
        lines = csv_content.strip().splitlines()
        assert lines[0] == RESULT_HEADER
        assert len(lines) == 4
        assert lines[1].startswith("T-1,205,")
        assert lines[3].startswith("T-3,205,")


class TestPartiallyInvalidCsv:
    @pytest.mark.asyncio
    async def test_csv_with_bad_rows_ends_partial(self, pipeline: JobsPipeline):
        # Частично неправильный файл: верные строки считаются, ошибочные
        # помечаются VALIDATION_ERROR, задание завершается со статусом PARTIAL.
        job_id = await submit_and_process(
            pipeline, csv_with_invalid_value_rows(valid_count=3, invalid_count=2)
        )

        snapshot = await pipeline.facade.get_job(job_id)
        assert snapshot.status is JobStatus.PARTIAL
        assert snapshot.total_rows == 5
        assert snapshot.succeeded_rows == 3
        assert snapshot.failed_rows == 2

        csv_content = await pipeline.facade.render_result_csv(job_id)
        lines = csv_content.strip().splitlines()
        assert len(lines) == 6
        # Верные строки: расчёт заполнен, поля ошибок пустые.
        assert lines[1].startswith("T-1,205,")
        assert lines[3].startswith("T-3,205,")
        # Ошибочные строки: расчёт пуст, код и причина ошибки заполнены.
        assert lines[4].startswith("BAD-1,,,,")
        assert ",VALIDATION_ERROR," in lines[4]
        assert ",VALIDATION_ERROR," in lines[5]

    @pytest.mark.asyncio
    async def test_all_rows_invalid_ends_failed(self, pipeline: JobsPipeline):
        # Полностью невалидный файл (по значениям): статус FAILED, все строки ошибочны.
        job_id = await submit_and_process(pipeline, fully_invalid_csv(3))

        snapshot = await pipeline.facade.get_job(job_id)
        assert snapshot.status is JobStatus.FAILED
        assert snapshot.succeeded_rows == 0
        assert snapshot.failed_rows == 3

        csv_content = await pipeline.facade.render_result_csv(job_id)
        lines = csv_content.strip().splitlines()
        assert all("VALIDATION_ERROR" in line for line in lines[1:])

    @pytest.mark.asyncio
    async def test_structurally_broken_csv_rejected_without_job(self, pipeline):
        # Сломанная структура (неверный заголовок) — весь файл отклоняется.
        with pytest.raises(InvalidCsvError):
            await pipeline.producer.submit(
                idempotency_key="key-1",
                csv_bytes=b"wrong,header,columns\n1,2,3\n",
            )

        assert pipeline.db.jobs == {}
        assert pipeline.broker.published_chunks == []

    @pytest.mark.asyncio
    async def test_structurally_broken_row_rejects_whole_file(self, pipeline):
        # Строка с неверным числом полей — тоже структурная ошибка всего файла.
        broken = (
            b"trip_id,route_id,distance_km,base_duration_min,departure_at,vehicle_type\r\n"
            b"T-1,WAW-POZ,310,195\r\n"
        )
        with pytest.raises(InvalidCsvError):
            await pipeline.producer.submit(idempotency_key="key-1", csv_bytes=broken)

        assert pipeline.db.jobs == {}


class TestChunkSize:
    @pytest.mark.asyncio
    async def test_rows_exceeding_chunk_size_split_and_processed(self, pipeline):
        # 7 строк при chunk_size=3 → 3 порции (3/3/1), все строки обработаны ровно раз.
        pipeline_small = JobsPipeline(chunk_size=3)
        job_id = await submit_and_process(pipeline_small, valid_csv(7))

        # Брокер получил три отдельные порции с корректными границами строк.
        chunk_sizes = [len(p["rows"]) for p in pipeline_small.broker.published_chunks]
        assert chunk_sizes == [3, 3, 1]
        numbers = [
            row["row_number"]
            for payload in pipeline_small.broker.published_chunks
            for row in payload["rows"]
        ]
        assert numbers == [1, 2, 3, 4, 5, 6, 7]

        snapshot = await pipeline_small.facade.get_job(job_id)
        assert snapshot.status is JobStatus.COMPLETED
        assert snapshot.total_rows == 7
        assert snapshot.succeeded_rows == 7

    @pytest.mark.asyncio
    async def test_exact_multiple_of_chunk_size(self, pipeline):
        pipeline_small = JobsPipeline(chunk_size=2)
        job_id = await submit_and_process(pipeline_small, valid_csv(4))

        assert [len(p["rows"]) for p in pipeline_small.broker.published_chunks] == [2, 2]
        snapshot = await pipeline_small.facade.get_job(job_id)
        assert snapshot.succeeded_rows == 4

    @pytest.mark.asyncio
    async def test_status_transitions_queued_running_completed(self, pipeline):
        pipeline_small = JobsPipeline(chunk_size=2)
        job_id, _ = await pipeline_small.producer.submit(
            idempotency_key="key-1", csv_bytes=valid_csv(4)
        )

        assert (await pipeline_small.facade.get_job(job_id)).status is JobStatus.QUEUED

        await pipeline_small.start_worker()
        await pipeline_small.deliver_chunk(chunk_index=0)
        assert (await pipeline_small.facade.get_job(job_id)).status is JobStatus.RUNNING

        await pipeline_small.deliver_chunk(chunk_index=1)
        snapshot = await pipeline_small.facade.get_job(job_id)
        assert snapshot.status is JobStatus.COMPLETED
        assert snapshot.succeeded_rows == 4


class TestEarlyDownloadForbidden:
    @pytest.mark.asyncio
    async def test_result_unavailable_before_and_during_processing(self, pipeline):
        pipeline_small = JobsPipeline(chunk_size=2)
        job_id, _ = await pipeline_small.producer.submit(
            idempotency_key="key-1", csv_bytes=valid_csv(4)
        )

        # Результат недоступен сразу после приёма задания.
        with pytest.raises(JobConflictError):
            await pipeline_small.facade.render_result_csv(job_id)

        # И в процессе обработки, пока не все порции завершены.
        await pipeline_small.start_worker()
        await pipeline_small.deliver_chunk(chunk_index=0)
        with pytest.raises(JobConflictError):
            await pipeline_small.facade.render_result_csv(job_id)

        await pipeline_small.deliver_chunk(chunk_index=1)
        csv_content = await pipeline_small.facade.render_result_csv(job_id)
        assert len(csv_content.strip().splitlines()) == 5  # заголовок + 4 строки


class TestIdempotency:
    @pytest.mark.asyncio
    async def test_same_key_same_file_returns_same_job(self, pipeline):
        csv_bytes = valid_csv(3)

        first_id, first_status = await pipeline.producer.submit(
            idempotency_key="key-1", csv_bytes=csv_bytes
        )
        second_id, second_status = await pipeline.producer.submit(
            idempotency_key="key-1", csv_bytes=csv_bytes
        )

        assert first_id == second_id
        assert first_status is JobStatus.QUEUED
        assert second_status is JobStatus.QUEUED
        # Одно задание, порции опубликованы один раз.
        assert len(pipeline.db.jobs) == 1
        assert len(pipeline.broker.published_chunks) == 1

    @pytest.mark.asyncio
    async def test_same_key_same_file_after_completion_replays_status(self, pipeline):
        csv_bytes = valid_csv(2)
        job_id = await submit_and_process(pipeline, csv_bytes)

        replayed_id, replayed_status = await pipeline.producer.submit(
            idempotency_key="key-1", csv_bytes=csv_bytes
        )

        assert replayed_id == job_id
        assert replayed_status is JobStatus.COMPLETED

    @pytest.mark.asyncio
    async def test_same_key_different_file_conflicts(self, pipeline):
        await pipeline.producer.submit(
            idempotency_key="key-1", csv_bytes=valid_csv(2)
        )

        with pytest.raises(JobConflictError):
            await pipeline.producer.submit(
                idempotency_key="key-1", csv_bytes=valid_csv(3)
            )

        assert len(pipeline.db.jobs) == 1

    @pytest.mark.asyncio
    async def test_different_key_same_file_creates_second_job(self, pipeline):
        csv_bytes = valid_csv(2)

        first_id, _ = await pipeline.producer.submit(
            idempotency_key="key-1", csv_bytes=csv_bytes
        )
        second_id, _ = await pipeline.producer.submit(
            idempotency_key="key-2", csv_bytes=csv_bytes
        )

        assert first_id != second_id
        assert len(pipeline.db.jobs) == 2
        assert len(pipeline.broker.published_chunks) == 2


class TestRedelivery:
    @pytest.mark.asyncio
    async def test_duplicate_chunk_delivery_does_not_duplicate_results(self, pipeline):
        # Повторная доставка сообщения: итоги не дублируются,
        # счётчики не меняются, CSV содержит каждую строку один раз.
        pipeline_small = JobsPipeline(chunk_size=2)
        job_id = await submit_and_process(pipeline_small, valid_csv(4))

        snapshot_before = await pipeline_small.facade.get_job(job_id)

        await pipeline_small.deliver_chunk(chunk_index=0)
        await pipeline_small.deliver_chunk(chunk_index=0)

        snapshot_after = await pipeline_small.facade.get_job(job_id)
        assert snapshot_after == snapshot_before

        csv_content = await pipeline_small.facade.render_result_csv(job_id)
        data_lines = csv_content.strip().splitlines()[1:]
        trip_ids = [line.split(",")[0] for line in data_lines]
        assert trip_ids == ["T-1", "T-2", "T-3", "T-4"]

    @pytest.mark.asyncio
    async def test_processed_rows_not_overwritten_by_failed_redelivery(self, pipeline):
        # Идемпотентная вставка итогов: при повторной доставке уже
        # обработанные строки не перезаписываются ошибками PROCESSING_FAILED.
        pipeline_small = JobsPipeline(chunk_size=3)
        job_id = await submit_and_process(
            pipeline_small, csv_with_invalid_value_rows(valid_count=2, invalid_count=1)
        )

        snapshot_before = await pipeline_small.facade.get_job(job_id)
        assert snapshot_before.status is JobStatus.PARTIAL

        # Прогноз «ломается» и повторная доставка порции падает с исчерпанием ретраев.
        pipeline_small.forecast.always_fail = True
        await pipeline_small.deliver_chunk(chunk_index=0)

        snapshot_after = await pipeline_small.facade.get_job(job_id)
        assert snapshot_after == snapshot_before
        csv_content = await pipeline_small.facade.render_result_csv(job_id)
        assert "PROCESSING_FAILED" not in csv_content


class TestWorkerRetries:
    @pytest.mark.asyncio
    async def test_transient_failure_retried_and_completed(self, pipeline):
        # Прогноз ломается на первых двух вызовах и восстанавливается:
        # воркер повторяет порцию и задание завершается успешно.
        flaky = JobsPipeline(
            chunk_size=2,
            retries=3,
            forecast=StubForecastService(failures_before_success=2),
        )
        job_id = await submit_and_process(flaky, valid_csv(4))

        snapshot = await flaky.facade.get_job(job_id)
        assert snapshot.status is JobStatus.COMPLETED
        assert snapshot.succeeded_rows == 4
        assert flaky.broker.dead_letters == []
        assert flaky.forecast.calls > 4  # были повторные попытки

    @pytest.mark.asyncio
    async def test_permanent_failure_goes_to_dlq_and_marks_rows(self, pipeline):
        broken = JobsPipeline(
            chunk_size=2,
            retries=2,
            retry_base_delay_sec=0.001,
            forecast=StubForecastService(always_fail=True),
        )
        job_id = await submit_and_process(broken, valid_csv(4))

        # Обе порции попали в DLQ.
        assert len(broken.broker.dead_letters) == 2
        snapshot = await broken.facade.get_job(job_id)
        assert snapshot.status is JobStatus.FAILED
        assert snapshot.failed_rows == 4

        csv_content = await broken.facade.render_result_csv(job_id)
        assert csv_content.count("PROCESSING_FAILED") == 4

    @pytest.mark.asyncio
    async def test_permanent_failure_with_partial_success(self, pipeline):
        # Один чанк успешен, другой навсегда падает: статус PARTIAL.
        broken = JobsPipeline(
            chunk_size=2,
            retries=1,
            retry_base_delay_sec=0.001,
            forecast=StubForecastService(always_fail=True),
        )
        job_id, _ = await broken.producer.submit(
            idempotency_key="key-1", csv_bytes=valid_csv(4)
        )
        await broken.start_worker()
        # Первая порция падает навсегда — прогноз «чиним» до второй.
        await broken.deliver_chunk(chunk_index=0)
        broken.forecast.always_fail = False
        await broken.deliver_chunk(chunk_index=1)

        snapshot = await broken.facade.get_job(job_id)
        assert snapshot.status is JobStatus.PARTIAL
        assert snapshot.succeeded_rows == 2
        assert snapshot.failed_rows == 2
        assert len(broken.broker.dead_letters) == 1


class TestOutbox:
    @pytest.mark.asyncio
    async def test_broker_outage_keeps_chunks_in_outbox(self, pipeline):
        pipeline_small = JobsPipeline(chunk_size=2)
        pipeline_small.broker.down = True

        job_id, status = await pipeline_small.producer.submit(
            idempotency_key="key-1", csv_bytes=valid_csv(4)
        )

        # Задание принято, но ни одна порция не опубликована.
        assert status is JobStatus.QUEUED
        assert pipeline_small.broker.published_chunks == []

        # Релей не может дослать: брокер всё ещё недоступен.
        with pytest.raises(ConnectionError):
            await pipeline_small.relay.republish_pending()
        # Все записи Outbox остаются непубликованными.
        assert pipeline_small.db.outbox
        assert all(not entry["published"] for entry in pipeline_small.db.outbox.values())

    @pytest.mark.asyncio
    async def test_outbox_relay_publishes_after_recovery(self, pipeline):
        pipeline_small = JobsPipeline(chunk_size=2)
        pipeline_small.broker.down = True
        job_id, _ = await pipeline_small.producer.submit(
            idempotency_key="key-1", csv_bytes=valid_csv(4)
        )

        # Брокер восстановился: релей досылает все порции из Outbox.
        pipeline_small.broker.down = False
        republished = await pipeline_small.relay.republish_pending()
        assert republished == 2
        assert len(pipeline_small.broker.published_chunks) == 2

        # Повторный проход ничего не находит: Outbox пуст.
        assert await pipeline_small.relay.republish_pending() == 0

        # Задание обрабатывается до конца после восстановления брокера.
        await pipeline_small.start_worker()
        await pipeline_small.deliver_published_chunks()
        snapshot = await pipeline_small.facade.get_job(job_id)
        assert snapshot.status is JobStatus.COMPLETED
