from __future__ import annotations

import csv
import io
from collections.abc import Sequence

from logistics_app_lesik.domain.job_exceptions import InvalidCsvError
from logistics_app_lesik.domain.job_models import RawJobRow

CSV_COLUMNS: tuple[str, ...] = (
    "trip_id",
    "route_id",
    "distance_km",
    "base_duration_min",
    "departure_at",
    "vehicle_type",
)


class CsvJobParser:
    """Разбор CSV с проверкой заголовка, лимита строк и структуры полей.

    Значения полей не валидируются: некорректная строка помечается
    ошибочной при обработке воркером, а не отклоняет весь файл.
    """

    def __init__(
        self,
        *,
        max_rows: int,
        columns: Sequence[str] = CSV_COLUMNS,
    ) -> None:
        self._max_rows = max_rows
        self._columns = tuple(columns)

    def parse(self, csv_bytes: bytes) -> list[RawJobRow]:
        records = [record for record in csv.reader(self._decoded(csv_bytes)) if record]
        if not records:
            raise InvalidCsvError("CSV file is empty")
        self._ensure_header(records[0])

        data_rows = records[1:]
        if not data_rows:
            raise InvalidCsvError("CSV file contains no data rows")
        if len(data_rows) > self._max_rows:
            raise InvalidCsvError(f"CSV file exceeds the limit of {self._max_rows} rows")
        return [self._row(number, values) for number, values in enumerate(data_rows, start=1)]

    def _decoded(self, csv_bytes: bytes) -> io.StringIO:
        try:
            return io.StringIO(csv_bytes.decode("utf-8-sig"))
        except UnicodeDecodeError as exc:
            raise InvalidCsvError("CSV file must be UTF-8 encoded") from exc

    def _ensure_header(self, values: list[str]) -> None:
        if values != list(self._columns):
            raise InvalidCsvError(
                f"invalid CSV header: expected '{','.join(self._columns)}'"
            )

    def _row(self, number: int, values: list[str]) -> RawJobRow:
        if len(values) != len(self._columns):
            raise InvalidCsvError(
                f"row {number} has {len(values)} fields, expected {len(self._columns)}"
            )
        return RawJobRow(
            row_number=number,
            trip_id=values[0],
            route_id=values[1],
            distance_km=values[2],
            base_duration_min=values[3],
            departure_at=values[4],
            vehicle_type=values[5],
        )
