"""Pydantic rule models and pure schema-aware configuration validation."""

from __future__ import annotations

from datetime import date, datetime, timezone
import hashlib
import json
import math
import re
import unicodedata
from typing import Annotated, Literal, Sequence

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictFloat,
    StrictInt,
    StrictStr,
    ValidationError,
    field_validator,
    model_validator,
)

from app.schemas.datasets import (
    DatasetColumn,
    DatasetSchemaDocument,
    LogicalType,
    normalize_column_name,
)

RuleType = Literal[
    "completeness",
    "uniqueness",
    "referential_integrity",
    "range",
    "freshness",
    "custom",
]
Severity = Literal["info", "warning", "error"]
NullPolicy = Literal["allow", "reject"]
UniqueNullPolicy = Literal["reject", "ignore"]
NonEmptyString = Annotated[StrictStr, Field(min_length=1)]
PositiveNumber = StrictInt | StrictFloat

CUSTOM_MAX_GROUP_DEPTH = 5
CUSTOM_MAX_LEAF_CONDITIONS = 50
CUSTOM_MAX_MEMBERSHIP_VALUES = 100
BUSINESS_KEY_SYSTEM_KEY_PREFIX = "business_key:v1:"


class RuleModel(BaseModel):
    """Base settings shared by request, response, and configuration models."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class RuleIdentityCreate(RuleModel):
    """Request to create a user-managed rule identity."""

    name: NonEmptyString
    rule_type: RuleType
    description: StrictStr | None = None


class RuleDescriptionUpdate(RuleModel):
    """Replacement rule description; null clears the description."""

    description: StrictStr | None


class RuleVersionCreate(RuleModel):
    """Request to create a new immutable rule version."""

    configuration: dict[str, object]
    severity: Severity
    enabled: StrictBool = True
    blocks_record: StrictBool = False
    reference_dataset_id: NonEmptyString | None = None

    @model_validator(mode="after")
    def validate_reference_dataset(self) -> "RuleVersionCreate":
        if self.reference_dataset_id is not None and not self.reference_dataset_id:
            raise ValueError("reference_dataset_id must not be empty")
        return self


class ActiveRuleVersionInfo(RuleModel):
    """Summary of a rule's explicitly activated version."""

    rule_version_id: NonEmptyString
    version: int = Field(gt=0)


class RuleResponse(RuleModel):
    """Rule identity including whether it is managed by the system."""

    rule_id: NonEmptyString
    dataset_id: NonEmptyString
    name: NonEmptyString
    rule_type: RuleType
    description: StrictStr | None
    system_key: NonEmptyString | None = None
    system_managed: StrictBool
    active_version: ActiveRuleVersionInfo | None = None

    @model_validator(mode="after")
    def consistent_system_identity(self) -> "RuleResponse":
        if self.system_managed != (self.system_key is not None):
            raise ValueError("system_managed must match whether system_key is present")
        return self


class RuleVersionConfigurationSnapshot(RuleModel):
    """Stored immutable JSON envelope, including its description snapshot."""

    format_version: StrictInt
    description_snapshot: StrictStr | None
    rule: dict[str, object]

    @model_validator(mode="after")
    def supported_format_version(self) -> "RuleVersionConfigurationSnapshot":
        if self.format_version != 1:
            raise ValueError("format_version must be 1")
        return self


class RuleVersionResponse(RuleModel):
    """Immutable rule-version details returned by the API."""

    rule_version_id: NonEmptyString
    rule_id: NonEmptyString
    version: int = Field(gt=0)
    configuration_json: RuleVersionConfigurationSnapshot | dict[str, object]
    severity: Severity
    enabled: StrictBool
    blocks_record: StrictBool = False
    reference_dataset_id: NonEmptyString | None = None
    created_at: NonEmptyString
    active: StrictBool = False

    @field_validator("configuration_json", mode="before")
    @classmethod
    def validate_configuration_json(cls, value: object) -> object:
        if isinstance(value, dict) and {
            "format_version",
            "description_snapshot",
            "rule",
        }.intersection(value):
            return RuleVersionConfigurationSnapshot.model_validate(value)
        return value


class CompletenessConfiguration(RuleModel):
    columns: list[NonEmptyString] = Field(min_length=1)
    treat_null_as_missing: StrictBool = True


class UniquenessConfiguration(RuleModel):
    columns: list[NonEmptyString] = Field(min_length=1)
    null_policy: UniqueNullPolicy


class ReferentialIntegrityConfiguration(RuleModel):
    columns: list[NonEmptyString] = Field(min_length=1)
    reference_columns: list[NonEmptyString] = Field(min_length=1)
    null_policy: NullPolicy


class RangeConfiguration(RuleModel):
    column: NonEmptyString
    value_type: Literal["integer", "number", "date", "datetime"]
    minimum: object = None
    maximum: object = None
    inclusive_minimum: StrictBool = True
    inclusive_maximum: StrictBool = True
    null_policy: NullPolicy

    @model_validator(mode="after")
    def validate_bounds(self) -> "RangeConfiguration":
        if "minimum" not in self.model_fields_set and "maximum" not in self.model_fields_set:
            raise ValueError("at least one of minimum or maximum is required")
        if "inclusive_minimum" in self.model_fields_set and "minimum" not in self.model_fields_set:
            raise ValueError("inclusive_minimum requires minimum")
        if "inclusive_maximum" in self.model_fields_set and "maximum" not in self.model_fields_set:
            raise ValueError("inclusive_maximum requires maximum")
        for name in ("minimum", "maximum"):
            if name in self.model_fields_set and _parse_range_bound(
                getattr(self, name), self.value_type
            ) is None:
                raise ValueError(f"{name} must match value_type {self.value_type}")
        if (
            "minimum" in self.model_fields_set
            and "maximum" in self.model_fields_set
            and _parse_range_bound(self.minimum, self.value_type)
            > _parse_range_bound(self.maximum, self.value_type)
        ):
            raise ValueError("minimum must not be greater than maximum")
        return self


class FreshnessConfiguration(RuleModel):
    column: NonEmptyString
    maximum_age: PositiveNumber
    unit: Literal["seconds", "minutes", "hours", "days"]
    null_policy: NullPolicy
    future_timestamp_policy: Literal["allow", "reject"]
    malformed_value_policy: Literal["reject", "warn"]

    @model_validator(mode="after")
    def positive_finite_age(self) -> "FreshnessConfiguration":
        if not _is_finite_number(self.maximum_age) or self.maximum_age <= 0:
            raise ValueError("maximum_age must be a positive finite number")
        return self


class CustomConfiguration(RuleModel):
    expression: dict[str, object]


class UniquenessRuleProof(RuleModel):
    """Evidence that an enabled uniqueness rule covers a complete column key."""

    columns: list[NonEmptyString] = Field(min_length=1)
    enabled: StrictBool
    null_policy: UniqueNullPolicy


_CONFIGURATION_MODELS: dict[str, type[RuleModel]] = {
    "completeness": CompletenessConfiguration,
    "uniqueness": UniquenessConfiguration,
    "referential_integrity": ReferentialIntegrityConfiguration,
    "range": RangeConfiguration,
    "freshness": FreshnessConfiguration,
    "custom": CustomConfiguration,
}

_CUSTOM_OPERATORS = {
    "eq",
    "ne",
    "gt",
    "gte",
    "lt",
    "lte",
    "in",
    "not_in",
    "is_null",
    "is_not_null",
    "contains",
    "starts_with",
    "ends_with",
}


def validate_rule_configuration(
    rule_type: RuleType,
    configuration: object,
    schema: DatasetSchemaDocument,
    *,
    reference_dataset_id: str | None = None,
    reference_schema: DatasetSchemaDocument | None = None,
    reference_uniqueness_rules: Sequence[UniquenessRuleProof | dict[str, object]] = (),
) -> dict[str, object]:
    """Validate a configuration shape and its column references without database access."""
    if rule_type not in _CONFIGURATION_MODELS:
        raise ValueError(f"unknown rule type: {rule_type}")
    if not isinstance(configuration, dict):
        raise ValueError("configuration must be a JSON object")
    try:
        model = _CONFIGURATION_MODELS[rule_type].model_validate(configuration)
    except ValidationError as exc:
        raise ValueError(str(exc)) from exc
    normalized = model.model_dump(mode="json")
    columns = _schema_columns(schema)

    if rule_type in ("completeness", "uniqueness"):
        _validate_columns(normalized["columns"], columns)
    elif rule_type == "referential_integrity":
        _validate_referential_integrity(
            normalized,
            schema,
            reference_dataset_id,
            reference_schema,
            reference_uniqueness_rules,
        )
    elif rule_type == "range":
        _validate_columns([normalized["column"]], columns)
        column = columns[normalize_column_name(normalized["column"])]
        if column.type != normalized["value_type"]:
            raise ValueError("range value_type must match the column's logical type")
    elif rule_type == "freshness":
        _validate_columns([normalized["column"]], columns)
        column = columns[normalize_column_name(normalized["column"])]
        if column.type != "datetime":
            raise ValueError("freshness column must have logical type datetime")
    else:
        _validate_custom_expression(normalized["expression"], columns)
    return normalized


def validate_freshness_value(value: object) -> datetime | None:
    """Parse only timezone-aware ISO-8601 datetime strings; return None if malformed."""
    return _parse_aware_datetime(value)


def canonical_uniqueness_identity(
    columns: Sequence[str], null_policy: str
) -> dict[str, object]:
    """Build the common canonical identity for equivalent uniqueness definitions."""
    if null_policy not in ("reject", "ignore"):
        raise ValueError("null_policy must be reject or ignore")
    normalized_columns = _normalized_column_set(columns)
    if not normalized_columns:
        raise ValueError("columns must be nonempty")
    return {"columns": normalized_columns, "null_policy": null_policy}


def canonical_business_key_fingerprint(
    columns: Sequence[str], null_policy: str = "reject"
) -> str:
    """Return the stable, versioned system key for a business-key uniqueness rule."""
    identity = canonical_uniqueness_identity(columns, null_policy)
    canonical_json = json.dumps(
        identity, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    digest = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
    return f"{BUSINESS_KEY_SYSTEM_KEY_PREFIX}{digest}"


def _validate_referential_integrity(
    configuration: dict[str, object],
    target_schema: DatasetSchemaDocument,
    reference_dataset_id: str | None,
    reference_schema: DatasetSchemaDocument | None,
    reference_uniqueness_rules: Sequence[UniquenessRuleProof | dict[str, object]],
) -> None:
    if not reference_dataset_id:
        raise ValueError("reference_dataset_id is required for referential_integrity")
    if reference_schema is None:
        raise ValueError("reference_schema is required for referential_integrity validation")

    source_names = configuration["columns"]
    reference_names = configuration["reference_columns"]
    if len(source_names) != len(reference_names):
        raise ValueError("columns and reference_columns must have equal lengths")
    source_columns = _schema_columns(target_schema)
    referenced_columns = _schema_columns(reference_schema)
    normalized_source = [normalize_column_name(name) for name in source_names]
    normalized_reference = [normalize_column_name(name) for name in reference_names]
    _validate_columns(source_names, source_columns)
    _validate_columns(reference_names, referenced_columns)
    for source_name, reference_name in zip(normalized_source, normalized_reference):
        source_type = source_columns[source_name].type
        reference_type = referenced_columns[reference_name].type
        if not _compatible_logical_types(source_type, reference_type):
            raise ValueError(
                f"referential-integrity columns {source_name} and {reference_name} "
                "have incompatible logical types"
            )

    reference_identity = tuple(sorted(normalized_reference))
    schema_key_identities = set()
    if reference_schema.primary_key:
        schema_key_identities.add(
            tuple(_normalized_column_set(reference_schema.primary_key))
        )
    schema_key_identities.update(
        tuple(_normalized_column_set(key)) for key in reference_schema.business_keys
    )
    if reference_identity in schema_key_identities:
        return

    compatible_policy = "ignore" if configuration["null_policy"] == "allow" else "reject"
    matching_enabled_rule = False
    for raw_proof in reference_uniqueness_rules:
        try:
            proof = (
                raw_proof
                if isinstance(raw_proof, UniquenessRuleProof)
                else UniquenessRuleProof.model_validate(raw_proof)
            )
        except ValidationError as exc:
            raise ValueError(f"invalid reference uniqueness proof: {exc}") from exc
        if not proof.enabled or tuple(_normalized_column_set(proof.columns)) != reference_identity:
            continue
        matching_enabled_rule = True
        if proof.null_policy == compatible_policy:
            return

    if matching_enabled_rule:
        raise ValueError(
            "reference uniqueness rule null_policy is incompatible with "
            "referential-integrity null_policy"
        )
    raise ValueError(
        "reference_columns must match a complete primary key, business key, "
        "or enabled uniqueness rule"
    )


def _validate_custom_expression(
    expression: object,
    columns: dict[str, DatasetColumn],
) -> None:
    counts = {"leaves": 0}

    def visit(node: object, group_depth: int) -> None:
        if not isinstance(node, dict):
            raise ValueError("custom expression nodes must be JSON objects")
        group_keys = set(node) & {"all", "any"}
        if group_keys:
            if len(node) != 1 or len(group_keys) != 1:
                raise ValueError("a custom group must contain exactly one all/any key")
            if group_depth >= CUSTOM_MAX_GROUP_DEPTH:
                raise ValueError("custom expressions may nest at most five group levels")
            group_name = next(iter(group_keys))
            children = node[group_name]
            if not isinstance(children, list) or not children:
                raise ValueError(f"{group_name} groups must contain at least one expression")
            for child in children:
                visit(child, group_depth + 1)
            return

        if set(node) - {"column", "op", "value"}:
            raise ValueError("custom expression contains unknown fields")
        if "column" not in node or "op" not in node:
            raise ValueError("custom leaf expressions require column and op")
        column_name = node["column"]
        operator = node["op"]
        if type(column_name) is not str or type(operator) is not str:
            raise ValueError("custom column and operator must be strings")
        normalized_name = normalize_column_name(column_name)
        if normalized_name not in columns:
            raise ValueError(f"unknown custom-rule column: {column_name}")
        if operator not in _CUSTOM_OPERATORS:
            raise ValueError(f"unknown custom-rule operator: {operator}")
        needs_value = operator not in {"is_null", "is_not_null"}
        if needs_value != ("value" in node):
            raise ValueError(f"operator {operator} has an invalid value field")
        if needs_value:
            _validate_custom_operand(operator, node["value"], columns[normalized_name].type)
        counts["leaves"] += 1
        if counts["leaves"] > CUSTOM_MAX_LEAF_CONDITIONS:
            raise ValueError("custom expressions may contain at most fifty leaf conditions")

    visit(expression, 0)


def _validate_custom_operand(operator: str, value: object, logical_type: LogicalType) -> None:
    if operator in {"in", "not_in"}:
        if type(value) is not list or not value:
            raise ValueError(f"{operator} requires a nonempty value list")
        if len(value) > CUSTOM_MAX_MEMBERSHIP_VALUES:
            raise ValueError("custom membership lists may contain at most one hundred values")
        for item in value:
            _validate_scalar(item, logical_type)
        return
    if operator in {"contains", "starts_with", "ends_with"}:
        if logical_type != "string" or type(value) is not str:
            raise ValueError(f"{operator} requires a string column and string value")
        return
    if operator in {"gt", "gte", "lt", "lte"} and logical_type in ("boolean", "string"):
        raise ValueError(f"{operator} is not valid for {logical_type} columns")
    _validate_scalar(value, logical_type)


def _validate_scalar(value: object, logical_type: LogicalType) -> None:
    if value is None:
        raise ValueError("custom rule operands cannot be null; use is_null/is_not_null")
    if logical_type == "string" and type(value) is str:
        return
    if logical_type == "integer" and type(value) is int:
        return
    if logical_type == "number" and _is_finite_number(value):
        return
    if logical_type == "boolean" and type(value) is bool:
        return
    if logical_type == "date" and _parse_date(value) is not None:
        return
    if logical_type == "datetime" and _parse_aware_datetime(value) is not None:
        return
    raise ValueError(f"custom operand does not match column type {logical_type}")


def _validate_columns(names: list[str], columns: dict[str, DatasetColumn]) -> None:
    normalized = [normalize_column_name(name) for name in names]
    if len(set(normalized)) != len(normalized):
        raise ValueError("column lists must not contain duplicate columns")
    unknown = [name for name, key in zip(names, normalized) if key not in columns]
    if unknown:
        raise ValueError(f"unknown column(s): {', '.join(unknown)}")


def _schema_columns(schema: DatasetSchemaDocument) -> dict[str, DatasetColumn]:
    return {normalize_column_name(column.name): column for column in schema.columns}


def _normalized_column_set(columns: Sequence[str]) -> list[str]:
    normalized = [normalize_column_name(column) for column in columns]
    if len(set(normalized)) != len(normalized):
        raise ValueError("column identity must not contain duplicates")
    return sorted(normalized)


def _compatible_logical_types(left: LogicalType, right: LogicalType) -> bool:
    return left == right or {left, right} == {"integer", "number"}


def _parse_date(value: object) -> date | None:
    if type(value) is not str or re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) is None:
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def _parse_range_bound(value: object, value_type: str) -> object | None:
    if value_type == "integer":
        return value if type(value) is int else None
    if value_type == "number":
        return value if _is_finite_number(value) else None
    if value_type == "date":
        return _parse_date(value)
    return _parse_aware_datetime(value)


def _is_finite_number(value: object) -> bool:
    return type(value) is int or (type(value) is float and math.isfinite(value))


def _parse_aware_datetime(value: object) -> datetime | None:
    if type(value) is not str:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(timezone.utc)
