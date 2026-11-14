"""Strict CSV parsing and physical row traceability tests."""

import pytest

from app.ingestion.csv import CsvInputError, parse_csv_bytes


def test_parser_tracks_physical_rows_through_quoted_newlines() -> None:
    rows = parse_csv_bytes(b"id,note\n1,\"first line\nsecond line\"\n2,third\n")

    assert [row.row_number for row in rows] == [3, 4]
    assert rows[0].payload == {"id": "1", "note": "first line\nsecond line"}
    assert rows[1].payload == {"id": "2", "note": "third"}


@pytest.mark.parametrize(
    "content",
    [
        b"",
        b",value\n1,one\n",
        b"id,ID\n1,one\n",
        b"id,value\n1\n",
        b'id\n"unclosed\n',
        b"\xff",
    ],
)
def test_parser_rejects_empty_or_ambiguous_csv(content: bytes) -> None:
    with pytest.raises(CsvInputError):
        parse_csv_bytes(content)


def test_parser_accepts_header_only_zero_record_csv() -> None:
    assert parse_csv_bytes(b"id,value\n") == []
