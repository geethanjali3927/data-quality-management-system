"""Pydantic models for dataset metadata and immutable schema documents."""

from datetime import date, datetime
import math
import re
from typing import Annotated, Literal
import unicodedata

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
    model_validator,
)


LogicalType = Literal["string", "integer", "number", "boolean", "date", "datetime"]
NonEmptyString = Annotated[StrictStr, Field(min_length=1)]


class DatasetModel(BaseModel):
    """Base settings shared by dataset models."""

    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, populate_by_name=True
    )


class DatasetCreate(DatasetModel):
    """User-supplied dataset identity and optional description."""

    name: NonEmptyString
    description: StrictStr | None = None


class DatasetDescriptionUpdate(DatasetModel):
    """Replacement dataset description; null clears the description."""

    description: StrictStr | None


class DatasetResponse(DatasetModel):
    """Dataset metadata returned by the API."""

    dataset_id: NonEmptyString
    name: NonEmptyString
    description: StrictStr | None
    created_at: NonEmptyString
    active_schema_version: "ActiveSchemaVersionInfo | None" = None


class ActiveSchemaVersionInfo(DatasetModel):
    """Summary of a dataset's explicitly activated schema version."""

    schema_version_id: NonEmptyString
    version: int = Field(gt=0)


class DatasetColumn(DatasetModel):
    """A column definition in a dataset schema document."""

    name: NonEmptyString
    type: LogicalType
    required: StrictBool = False
    nullable: StrictBool = True
    default: object = None

    @model_validator(mode="after")
    def validate_default(self) -> "DatasetColumn":
        if "default" not in self.model_fields_set:
            return self
        if self.default is None:
            if not self.nullable:
                raise ValueError("a null default requires nullable=true")
            return self
        if not _is_value_of_type(self.default, self.type):
            raise ValueError(f"default value does not match column type {self.type}")
        return self


class DatasetSchemaDocument(DatasetModel):
    """Validated logical schema stored as an immutable schema version."""

    format_version: StrictInt
    columns: list[DatasetColumn] = Field(min_length=1)
    primary_key: list[NonEmptyString] = Field(default_factory=list)
    business_keys: list[list[NonEmptyString]] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_references(self) -> "DatasetSchemaDocument":
        if self.format_version != 1:
            raise ValueError("format_version must be 1")
        column_map = _column_map(self.columns)
        if len(column_map) != len(self.columns):
            raise ValueError("column names must be unique ignoring case and Unicode normalization")

        primary_key = _normalize_unique_names(self.primary_key, "primary_key")
        for normalized_name in primary_key:
            column = column_map.get(normalized_name)
            if column is None:
                raise ValueError(f"unknown primary-key column: {normalized_name}")
            if not column.required or column.nullable:
                raise ValueError(
                    "primary-key columns must have required=true and nullable=false"
                )

        business_key_identities: set[tuple[str, ...]] = set()
        for key in self.business_keys:
            if not key:
                raise ValueError("business keys must contain at least one column")
            normalized_columns = _normalize_unique_names(key, "business-key columns")
            for normalized_name in normalized_columns:
                if normalized_name not in column_map:
                    raise ValueError(f"unknown business-key column: {normalized_name}")
            identity = tuple(sorted(normalized_columns))
            if identity in business_key_identities:
                raise ValueError("business keys must not contain duplicate column sets")
            business_key_identities.add(identity)
        return self


class SchemaVersionResponse(DatasetModel):
    """An immutable schema version returned by the API."""

    schema_version_id: NonEmptyString
    dataset_id: NonEmptyString
    version: int = Field(gt=0)
    schema_document: DatasetSchemaDocument = Field(alias="schema")
    created_at: NonEmptyString
    active: StrictBool = False


def normalize_column_name(name: str) -> str:
    """Return the approved case-insensitive, Unicode-stable column identity."""
    return unicodedata.normalize(
        "NFC", unicodedata.normalize("NFC", name).casefold()
    )


def _column_map(columns: list[DatasetColumn]) -> dict[str, DatasetColumn]:
    return {normalize_column_name(column.name): column for column in columns}


def _normalize_unique_names(names: list[str], field_name: str) -> list[str]:
    normalized = [normalize_column_name(name) for name in names]
    if len(set(normalized)) != len(normalized):
        raise ValueError(f"{field_name} must not contain duplicate columns")
    return normalized


def _is_value_of_type(value: object, logical_type: LogicalType) -> bool:
    if logical_type == "string":
        return type(value) is str
    if logical_type == "integer":
        return type(value) is int
    if logical_type == "number":
        return _is_finite_number(value)
    if logical_type == "boolean":
        return type(value) is bool
    if logical_type == "date":
        return _valid_date(value)
    if logical_type == "datetime":
        return _valid_aware_datetime(value)
    return False


def _is_finite_number(value: object) -> bool:
    return type(value) is int or (type(value) is float and math.isfinite(value))


def _valid_date(value: object) -> bool:
    if type(value) is not str or re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) is None:
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def _valid_aware_datetime(value: object) -> bool:
    if type(value) is not str:
        return False
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return parsed.tzinfo is not None and parsed.utcoffset() is not None
