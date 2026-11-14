"""Focused tests for schema-based record transformation and classification."""

import pytest

from app.quarantine.classification import classify_record
from app.schemas.datasets import DatasetSchemaDocument
from app.transformation.records import transform_record


def _schema() -> DatasetSchemaDocument:
    return DatasetSchemaDocument.model_validate(
        {
            "format_version": 1,
            "columns": [
                {"name": "Name", "type": "string", "nullable": True},
                {"name": "Age", "type": "integer"},
                {"name": "Amount", "type": "number"},
                {"name": "Enabled", "type": "boolean"},
                {"name": "Day", "type": "date"},
                {"name": "Created", "type": "datetime"},
                {
                    "name": "Defaulted",
                    "type": "string",
                    "required": True,
                    "default": "fallback",
                },
                {
                    "name": "MustExist",
                    "type": "string",
                    "required": True,
                    "nullable": False,
                },
                {"name": "Optional", "type": "string"},
            ],
        }
    )


def test_transform_normalizes_types_defaults_and_timezone() -> None:
    result = transform_record(
        {
            "name": None,
            "AGE": "12",
            "amount": "2.50",
            "enabled": "TRUE",
            "day": "2024-02-29",
            "created": "2024-01-02T03:04:05+05:30",
            "mustexist": "present",
        },
        _schema(),
    )

    assert result.issues == ()
    assert result.payload == {
        "Name": None,
        "Age": 12,
        "Amount": 2.5,
        "Enabled": True,
        "Day": "2024-02-29",
        "Created": "2024-01-01T21:34:05.000000Z",
        "Defaulted": "fallback",
        "MustExist": "present",
    }


def test_explicit_null_does_not_apply_default() -> None:
    schema = DatasetSchemaDocument.model_validate(
        {
            "format_version": 1,
            "columns": [
                {"name": "value", "type": "string", "nullable": True, "default": "x"}
            ],
        }
    )

    result = transform_record({"value": None}, schema)

    assert result.payload == {"value": None}
    assert result.issues == ()


@pytest.mark.parametrize(
    ("payload", "expected_issue"),
    [
        ({"Age": "12.5"}, "INVALID_VALUE"),
        ({"Amount": "9007199254740993"}, "INVALID_VALUE"),
        ({"MustExist": None}, "NULL_NOT_ALLOWED"),
        ({"MustExist": "ok", "unknown": 1}, "UNKNOWN_FIELD"),
        ({"MustExist": "ok", "AGE": 1, "Age": 2}, "DUPLICATE_FIELD"),
        ({"Age": 1}, "MISSING_REQUIRED_FIELD"),
        ({"MustExist": "ok", "Created": "2024-01-02T03:04:05"}, "INVALID_VALUE"),
    ],
)
def test_transform_rejects_invalid_values_without_coercion(
    payload: dict[str, object], expected_issue: str
) -> None:
    result = transform_record(payload, _schema())

    assert expected_issue in {issue.error_code for issue in result.issues}


def test_boolean_is_not_accepted_as_integer() -> None:
    schema = DatasetSchemaDocument.model_validate(
        {
            "format_version": 1,
            "columns": [{"name": "count", "type": "integer"}],
        }
    )

    result = transform_record({"count": True}, schema)

    assert result.issues[0].error_code == "INVALID_VALUE"


def test_only_blocking_findings_quarantine() -> None:
    assert classify_record(has_blocking_violation=False) == "clean"
    assert classify_record(has_blocking_violation=True) == "quarantined"
