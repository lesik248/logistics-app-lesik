"""Фикстуры интеграционных тестов заданий."""

from __future__ import annotations

import pytest

from jobs_doubles import JobsPipeline


@pytest.fixture
def pipeline() -> JobsPipeline:
    return JobsPipeline()
