from __future__ import annotations


class InvalidCsvError(Exception):
    """Неверный заголовок, превышение лимита строк или сломанная структура CSV."""

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


class JobConflictError(Exception):
    """Повтор запроса с тем же ключом, но другим файлом либо запрос результата до завершения."""

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


class JobNotFoundError(Exception):
    """Задание не найдено или удалено."""

    def __init__(self, job_id: str) -> None:
        super().__init__(f"Job {job_id} not found")
        self.job_id = job_id


class IdempotencyKeyTakenError(Exception):
    """Внутренняя ошибка: конкурентная вставка задания с тем же ключом."""
