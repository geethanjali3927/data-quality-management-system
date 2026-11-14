"""Strict, bounded CSV parsing for uploaded source files."""

import csv
import io
from dataclasses import dataclass
from typing import Any

from app.schemas.datasets import normalize_column_name


MAX_CSV_BYTES = 10 * 1024 * 1024


class CsvInputError(ValueError):
    """Raised when an uploaded CSV cannot be parsed without ambiguity."""


@dataclass(frozen=True)
class CsvRecord:
    """One parsed CSV record and its physical ending line number."""

    row_number: int
    payload: dict[str, Any]


def parse_csv_bytes(content: bytes) -> list[CsvRecord]:
    """Parse CSV headers and rows while preserving each field as source text."""
    if not content:
        raise CsvInputError("CSV file is empty and has no header row.")
    if len(content) > MAX_CSV_BYTES:
        raise CsvInputError("CSV file exceeds the 10 MiB upload limit.")
    try:
        text = content.decode("utf-8-sig", errors="strict")
    except UnicodeDecodeError as exc:
        raise CsvInputError("CSV file must use UTF-8 encoding.") from exc

    try:
        reader = csv.reader(io.StringIO(text, newline=""), strict=True)
        source_headers = next(reader, None)
        if not source_headers or any(not header.strip() for header in source_headers):
            raise CsvInputError("CSV file must contain non-empty column headers.")
        headers = [header.strip() for header in source_headers]
        identities = [normalize_column_name(header) for header in headers]
        if len(set(identities)) != len(identities):
            raise CsvInputError("CSV column headers must be unique.")

        records: list[CsvRecord] = []
        for values in reader:
            row_number = reader.line_num
            if len(values) != len(headers):
                raise CsvInputError(
                    f"CSV row {row_number} has a different number of values than the header."
                )
            records.append(
                CsvRecord(
                    row_number=row_number,
                    payload=dict(zip(headers, values, strict=True)),
                )
            )
        return records
    except csv.Error as exc:
        raise CsvInputError("CSV file contains malformed quoting or rows.") from exc
