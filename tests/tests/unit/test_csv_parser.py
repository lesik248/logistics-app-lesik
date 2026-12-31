"""Unit-тесты CsvJobParser: разбор заголовка, лимита строк и структуры CSV."""

import pytest

from logistics_app_lesik.domain.job_exceptions import InvalidCsvError
from logistics_app_lesik.jobs.app.parser import CSV_COLUMNS, CsvJobParser

VALID_HEADER = "trip_id,route_id,distance_km,base_duration_min,departure_at,vehicle_type"

VALID_ROW = "T-1,WAW-POZ,310,195,2026-12-28T08:00:00+01:00,truck"


def build_csv(*data_rows: str, header: str = VALID_HEADER) -> bytes:
    lines = [header, *data_rows]
    return "\r\n".join(lines).encode("utf-8")


def make_parser(max_rows: int = 10) -> CsvJobParser:
    return CsvJobParser(max_rows=max_rows)


class TestValidCsv:
    def test_valid_csv_parses_all_rows(self):
        parser = make_parser()
        csv_bytes = build_csv(VALID_ROW, VALID_ROW.replace("T-1", "T-2"))

        rows = parser.parse(csv_bytes)

        assert len(rows) == 2
        first = rows[0]
        assert first.row_number == 1
        assert first.trip_id == "T-1"
        assert first.route_id == "WAW-POZ"
        assert first.distance_km == "310"
        assert first.base_duration_min == "195"
        assert first.departure_at == "2026-12-28T08:00:00+01:00"
        assert first.vehicle_type == "truck"

    def test_row_numbers_are_sequential_from_one(self):
        parser = make_parser()
        csv_bytes = build_csv(*[VALID_ROW.replace("T-1", f"T-{i}") for i in range(1, 4)])

        rows = parser.parse(csv_bytes)

        assert [row.row_number for row in rows] == [1, 2, 3]
        assert [row.trip_id for row in rows] == ["T-1", "T-2", "T-3"]

    def test_bom_is_stripped_from_utf8_with_signature(self):
        parser = make_parser()
        csv_bytes = b"\xef\xbb\xbf" + build_csv(VALID_ROW)

        rows = parser.parse(csv_bytes)

        assert len(rows) == 1
        assert rows[0].trip_id == "T-1"

    def test_blank_lines_are_ignored(self):
        parser = make_parser()
        csv_bytes = build_csv(VALID_ROW, "", VALID_ROW.replace("T-1", "T-2"))

        rows = parser.parse(csv_bytes)

        assert len(rows) == 2

    def test_values_are_not_validated_at_parse_time(self):
        # Ключевая особенность парсера: некорректные значения не отклоняют
        # файл — они помечаются ошибочными позже, при обработке воркером.
        parser = make_parser()
        csv_bytes = build_csv(
            "T-1,,abc,-5,2026-12-28T08:00:00,spaceship",
        )

        rows = parser.parse(csv_bytes)

        assert len(rows) == 1
        assert rows[0].distance_km == "abc"
        assert rows[0].vehicle_type == "spaceship"


class TestInvalidCsv:
    def test_empty_file_rejected(self):
        with pytest.raises(InvalidCsvError, match="empty"):
            make_parser().parse(b"")

    def test_header_only_rejected(self):
        with pytest.raises(InvalidCsvError, match="no data rows"):
            make_parser().parse(build_csv())

    def test_non_utf8_rejected(self):
        with pytest.raises(InvalidCsvError, match="UTF-8"):
            make_parser().parse(b"\xff\xfeT-1;WAW-POZ\n")

    @pytest.mark.parametrize(
        "header",
        [
            # Порядок колонок изменён
            "route_id,trip_id,distance_km,base_duration_min,departure_at,vehicle_type",
            # Отсутствует колонка
            "trip_id,route_id,distance_km,base_duration_min,departure_at",
            # Лишняя колонка
            VALID_HEADER + ",extra",
            # Другой регистр
            VALID_HEADER.upper(),
        ],
    )
    def test_wrong_header_rejected(self, header: str):
        csv_bytes = build_csv(VALID_ROW, header=header)
        with pytest.raises(InvalidCsvError, match="header"):
            make_parser().parse(csv_bytes)

    def test_row_with_wrong_field_count_rejects_whole_file(self):
        csv_bytes = build_csv(VALID_ROW, "T-2,WAW-POZ,310,195")

        with pytest.raises(InvalidCsvError, match="row 2 has 4 fields"):
            make_parser().parse(csv_bytes)

    def test_row_with_extra_field_rejected(self):
        csv_bytes = build_csv(VALID_ROW, VALID_ROW + ",extra")

        with pytest.raises(InvalidCsvError, match="row 2 has 7 fields"):
            make_parser().parse(csv_bytes)


class TestRowLimit:
    def test_rows_at_exact_limit_allowed(self):
        max_rows = 3
        parser = make_parser(max_rows=max_rows)
        csv_bytes = build_csv(*[VALID_ROW.replace("T-1", f"T-{i}") for i in range(1, max_rows + 1)])

        rows = parser.parse(csv_bytes)

        assert len(rows) == max_rows

    def test_rows_over_limit_rejected(self):
        max_rows = 3
        parser = make_parser(max_rows=max_rows)
        csv_bytes = build_csv(*[VALID_ROW.replace("T-1", f"T-{i}") for i in range(1, max_rows + 2)])

        with pytest.raises(InvalidCsvError, match="exceeds the limit of 3 rows"):
            parser.parse(csv_bytes)


def test_default_columns_match_domain_contract():
    # Заголовок результата и парсер должны быть согласованы с доменом.
    assert CSV_COLUMNS == (
        "trip_id",
        "route_id",
        "distance_km",
        "base_duration_min",
        "departure_at",
        "vehicle_type",
    )
