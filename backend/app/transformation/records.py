"""Deterministic, schema-driven normalization of incoming JSON records."""

from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import math
import re
from typing import Any

from app.schemas.datasets import DatasetSchemaDocument, normalize_column_name


@dataclass(frozen=True)
class TransformationIssue:
    """A field-level transformation failure that can be persisted for quarantine."""

    field_name: str | None
    error_code: str
    message: str


@dataclass(frozen=True)
class TransformationResult:
    """Normalized fields and all issues found while transforming one source record."""

    payload: dict[str, Any]
    issues: tuple[TransformationIssue, ...]


def transform_record(
    payload: dict[str, Any], schema: DatasetSchemaDocument
) -> TransformationResult:
    """Normalize a record without altering its source values or filling explicit nulls.

    Keys are matched using the schema's NFC-normalized, case-insensitive identity.
    Successful output uses the schema's declared spelling. Any invalid or unknown
    field produces an issue and therefore must not be published as a clean record.
    """
    columns = {
        normalize_column_name(column.name): column for column in schema.columns
    }
    source_values: dict[str, tuple[str, Any]] = {}
    issues: list[TransformationIssue] = []

    for raw_name, value in payload.items():
        if type(raw_name) is not str:
            issues.append(
                TransformationIssue(None, "INVALID_FIELD_NAME", "Field names must be strings.")
            )
            continue
        normalized_name = normalize_column_name(raw_name)
        if normalized_name in source_values:
            issues.append(
                TransformationIssue(
                    raw_name,
                    "DUPLICATE_FIELD",
                    "Multiple source fields resolve to the same schema column.",
                )
            )
            continue
        if normalized_name not in columns:
            issues.append(
                TransformationIssue(
                    raw_name, "UNKNOWN_FIELD", "The source field is not defined by the schema."
                )
            )
            continue
        source_values[normalized_name] = (raw_name, value)

    normalized_payload: dict[str, Any] = {}
    for normalized_name, column in columns.items():
        if normalized_name in source_values:
            source_name, value = source_values[normalized_name]
        elif "default" in column.model_fields_set:
            source_name, value = column.name, column.default
        else:
            if column.required:
                issues.append(
                    TransformationIssue(
                        column.name, "MISSING_REQUIRED_FIELD", "A required field is absent."
                    )
                )
            continue

        if value is None:
            if not column.nullable:
                issues.append(
                    TransformationIssue(
                        source_name,
                        "NULL_NOT_ALLOWED",
                        "Null is not allowed for this schema column.",
                    )
                )
            else:
                normalized_payload[column.name] = None
            continue

        try:
            normalized_payload[column.name] = _normalize_value(value, column.type)
        except (TypeError, ValueError, OverflowError) as exc:
            issues.append(
                TransformationIssue(
                    source_name,
                    "INVALID_VALUE",
                    f"Value cannot be normalized as {column.type}: {exc}",
                )
            )

    return TransformationResult(normalized_payload, tuple(issues))


def _normalize_value(value: object, logical_type: str) -> object:
    if logical_type == "string":
        if type(value) is not str:
            raise TypeError("expected a string")
        return value

    if logical_type == "integer":
        if type(value) is int:
            return value
        if type(value) is str and re.fullmatch(r"[+-]?\d+", value):
            return int(value)
        raise TypeError("expected an integer or an integer-form string")

    if logical_type == "number":
        exact_decimal: Decimal | None = None
        if type(value) in (int, float):
            number = float(value)
        elif type(value) is str and re.fullmatch(
            r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?", value
        ):
            try:
                exact_decimal = Decimal(value)
                number = float(exact_decimal)
            except (InvalidOperation, OverflowError) as exc:
                raise ValueError("numeric text cannot be represented") from exc
        else:
            raise TypeError("expected a finite number or numeric-form string")
        if not math.isfinite(number):
            raise ValueError("number must be finite")
        if type(value) is int and int(number) != value:
            raise ValueError("integer cannot be represented without precision loss")
        if (
            exact_decimal is not None
            and exact_decimal == exact_decimal.to_integral_value()
            and int(number) != int(exact_decimal)
        ):
            raise ValueError("integer-form number cannot be represented without precision loss")
        return number

    if logical_type == "boolean":
        if type(value) is bool:
            return value
        if type(value) is str and value.casefold() in {"true", "false"}:
            return value.casefold() == "true"
        raise TypeError("expected a boolean or true/false string")

    if logical_type == "date":
        if type(value) is not str:
            raise TypeError("expected an ISO-8601 date string")
        parsed_date = date.fromisoformat(value)
        if parsed_date.isoformat() != value:
            raise ValueError("date must use YYYY-MM-DD format")
        return parsed_date.isoformat()

    if logical_type == "datetime":
        if type(value) is not str:
            raise TypeError("expected a timezone-aware ISO-8601 datetime string")
        parsed_datetime = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed_datetime.tzinfo is None or parsed_datetime.utcoffset() is None:
            raise ValueError("datetime must include a timezone offset")
        return (
            parsed_datetime.astimezone(timezone.utc)
            .isoformat(timespec="microseconds")
            .replace("+00:00", "Z")
        )

    raise ValueError(f"unsupported logical type: {logical_type}")
