"""Tests for dataset schema Pydantic models."""

import pytest
from pydantic import ValidationError

from app.schemas.datasets import DatasetColumn, DatasetSchemaDocument


def test_valid_dataset_schema_accepts_keys_and_typed_defaults() -> None:
    schema = DatasetSchemaDocument.model_validate(
        {
            "format_version": 1,
            "columns": [
                {"name": "order_id", "type": "integer", "required": True, "nullable": False},
                {"name": "region", "type": "string", "default": "west"},
                {"name": "optional", "type": "string"},
            ],
            "primary_key": ["order_id"],
            "business_keys": [["region", "order_id"]],
        }
    )

    assert schema.primary_key == ["order_id"]
    assert schema.business_keys[0] == ["region", "order_id"]
    assert "default" not in schema.columns[2].model_fields_set


@pytest.mark.parametrize(
    "payload",
    [
        {"columns": [{"name": "id", "type": "integer"}, {"name": "ID", "type": "string"}]},
        {
            "columns": [{"name": "id", "type": "integer", "required": True}],
            "primary_key": ["missing"],
        },
        {
            "columns": [{"name": "id", "type": "integer", "required": True, "nullable": True}],
            "primary_key": ["id"],
        },
        {
            "columns": [{"name": "value", "type": "integer", "default": "1"}],
        },
        {
            "columns": [{"name": "value", "type": "string", "nullable": False, "default": None}],
        },
        {
            "columns": [{"name": "id", "type": "integer"}],
            "business_keys": [["unknown"]],
        },
        {
            "columns": [{"name": "id", "type": "integer"}],
            "extra": True,
        },
    ],
)
def test_invalid_dataset_schema_is_rejected(payload: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        DatasetSchemaDocument.model_validate({"format_version": 1, **payload})


@pytest.mark.parametrize("format_version", [True, "1", 2, 0, -1])
def test_unsupported_or_non_integer_schema_format_version_is_rejected(
    format_version: object,
) -> None:
    with pytest.raises(ValidationError):
        DatasetSchemaDocument.model_validate(
            {
                "format_version": format_version,
                "columns": [{"name": "id", "type": "integer"}],
            }
        )


def test_schema_format_version_is_required_and_strict_integer_one() -> None:
    with pytest.raises(ValidationError):
        DatasetSchemaDocument.model_validate(
            {"columns": [{"name": "id", "type": "integer"}]}
        )
    schema = DatasetSchemaDocument.model_validate(
        {"format_version": 1, "columns": [{"name": "id", "type": "integer"}]}
    )
    assert schema.format_version == 1


def test_explicit_null_default_is_not_treated_as_missing() -> None:
    column = DatasetColumn.model_validate(
        {"name": "comment", "type": "string", "nullable": True, "default": None}
    )

    assert "default" in column.model_fields_set
    assert column.default is None


def test_duplicate_composed_unicode_column_names_are_rejected() -> None:
    with pytest.raises(ValidationError):
        DatasetSchemaDocument.model_validate(
            {
                "format_version": 1,
                "columns": [
                    {"name": "é", "type": "string"},
                    {"name": "e\u0301", "type": "string"},
                ]
            }
        )
