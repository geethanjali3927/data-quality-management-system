"""Tests for rule models and pure configuration validators."""

import hashlib
import json
import re

import pytest
from pydantic import ValidationError

from app.schemas.datasets import DatasetSchemaDocument
from app.schemas.rules import (
    CUSTOM_MAX_LEAF_CONDITIONS,
    RuleIdentityCreate,
    RuleVersionConfigurationSnapshot,
    RuleVersionCreate,
    RuleVersionResponse,
    UniquenessRuleProof,
    canonical_business_key_fingerprint,
    canonical_uniqueness_identity,
    validate_freshness_value,
    validate_rule_configuration,
)


def schema(
    *,
    columns: list[dict[str, object]] | None = None,
    primary_key: list[str] | None = None,
    business_keys: list[list[str]] | None = None,
) -> DatasetSchemaDocument:
    return DatasetSchemaDocument.model_validate(
        {
            "format_version": 1,
            "columns": columns
            if columns is not None
            else [
                {"name": "id", "type": "integer", "required": True, "nullable": False},
                {"name": "account", "type": "string"},
                {"name": "created", "type": "datetime"},
            ],
            "primary_key": primary_key if primary_key is not None else ["id"],
            "business_keys": (
                business_keys
                if business_keys is not None
                else [["account", "id"]]
            ),
        }
    )


def test_all_non_referential_rule_configurations_validate() -> None:
    document = schema()
    cases = [
        ("completeness", {"columns": ["account"]}),
        ("uniqueness", {"columns": ["account", "id"], "null_policy": "reject"}),
        (
            "range",
            {
                "column": "id",
                "value_type": "integer",
                "minimum": 1,
                "inclusive_minimum": True,
                "null_policy": "reject",
            },
        ),
        (
            "freshness",
            {
                "column": "created",
                "maximum_age": 2,
                "unit": "hours",
                "null_policy": "allow",
                "future_timestamp_policy": "reject",
                "malformed_value_policy": "warn",
            },
        ),
        (
            "custom",
            {
                "expression": {
                    "all": [
                        {"column": "id", "op": "gte", "value": 1},
                        {"column": "account", "op": "is_not_null"},
                    ]
                }
            },
        ),
    ]

    for rule_type, config in cases:
        assert validate_rule_configuration(rule_type, config, document)


def test_referential_integrity_accepts_complete_composite_business_key() -> None:
    target = schema(
        columns=[
            {"name": "local_a", "type": "integer"},
            {"name": "local_b", "type": "string"},
        ],
        primary_key=[],
        business_keys=[],
    )
    reference = schema(
        columns=[
            {"name": "remote_a", "type": "integer"},
            {"name": "remote_b", "type": "string"},
        ],
        primary_key=[],
        business_keys=[["remote_a", "remote_b"]],
    )

    result = validate_rule_configuration(
        "referential_integrity",
        {
            "columns": ["local_a", "local_b"],
            "reference_columns": ["remote_a", "remote_b"],
            "null_policy": "allow",
        },
        target,
        reference_dataset_id="reference",
        reference_schema=reference,
    )
    assert result["reference_columns"] == ["remote_a", "remote_b"]


def test_referential_integrity_accepts_enabled_compatible_composite_rule() -> None:
    target = schema(
        columns=[
            {"name": "local_a", "type": "integer"},
            {"name": "local_b", "type": "string"},
        ],
        primary_key=[],
        business_keys=[],
    )
    reference = schema(
        columns=[
            {"name": "remote_a", "type": "integer"},
            {"name": "remote_b", "type": "string"},
        ],
        primary_key=[],
        business_keys=[],
    )
    proof = UniquenessRuleProof(
        columns=["remote_a", "remote_b"], enabled=True, null_policy="ignore"
    )
    config = {
        "columns": ["local_a", "local_b"],
        "reference_columns": ["remote_a", "remote_b"],
        "null_policy": "allow",
    }

    assert validate_rule_configuration(
        "referential_integrity",
        config,
        target,
        reference_dataset_id="reference",
        reference_schema=reference,
        reference_uniqueness_rules=[proof],
    )


@pytest.mark.parametrize(
    "proof",
    [
        {"columns": ["remote_a", "remote_b"], "enabled": False, "null_policy": "ignore"},
        {"columns": ["remote_a", "remote_b"], "enabled": True, "null_policy": "reject"},
        {"columns": ["remote_a"], "enabled": True, "null_policy": "ignore"},
        {"columns": ["remote_b"], "enabled": True, "null_policy": "ignore"},
    ],
)
def test_referential_integrity_rejects_disabled_incompatible_or_partial_unique_proof(
    proof: dict[str, object],
) -> None:
    target = schema(
        columns=[
            {"name": "local_a", "type": "integer"},
            {"name": "local_b", "type": "string"},
        ],
        primary_key=[],
        business_keys=[],
    )
    reference = schema(
        columns=[
            {"name": "remote_a", "type": "integer"},
            {"name": "remote_b", "type": "string"},
        ],
        primary_key=[],
        business_keys=[],
    )
    config = {
        "columns": ["local_a", "local_b"],
        "reference_columns": ["remote_a", "remote_b"],
        "null_policy": "allow",
    }
    expected_error = (
        "incompatible" if proof["enabled"] and proof["columns"] == ["remote_a", "remote_b"]
        else "complete primary key"
    )

    with pytest.raises(ValueError, match=expected_error):
        validate_rule_configuration(
            "referential_integrity",
            config,
            target,
            reference_dataset_id="reference",
            reference_schema=reference,
            reference_uniqueness_rules=[proof],
        )


@pytest.mark.parametrize(
    ("rule_type", "config"),
    [
        ("completeness", {}),
        ("completeness", {"columns": ["missing"]}),
        ("completeness", {"columns": ["account"], "unexpected": 1}),
        ("uniqueness", {"columns": ["account"], "null_policy": "allow"}),
        (
            "range",
            {"column": "account", "value_type": "integer", "minimum": 1, "null_policy": "reject"},
        ),
        (
            "range",
            {"column": "id", "value_type": "integer", "minimum": True, "null_policy": "reject"},
        ),
        (
            "freshness",
            {
                "column": "created",
                "maximum_age": 1,
                "unit": "hours",
                "null_policy": "allow",
                "future_timestamp_policy": "warn",
                "malformed_value_policy": "warn",
            },
        ),
        ("custom", {"expression": {"all": []}}),
        (
            "custom",
            {"expression": {"column": "id", "op": "shell", "value": 3}},
        ),
    ],
)
def test_invalid_rule_configurations_are_rejected(
    rule_type: str, config: dict[str, object]
) -> None:
    with pytest.raises(ValueError):
        validate_rule_configuration(rule_type, config, schema())


def test_custom_dsl_enforces_depth_leaf_and_membership_limits() -> None:
    deep_group: dict[str, object] = {"column": "id", "op": "eq", "value": 1}
    for _ in range(6):
        deep_group = {"all": [deep_group]}
    with pytest.raises(ValueError, match="five group levels"):
        validate_rule_configuration("custom", {"expression": deep_group}, schema())

    leaves = [{"column": "id", "op": "eq", "value": i} for i in range(51)]
    with pytest.raises(ValueError, match="fifty leaf"):
        validate_rule_configuration(
            "custom", {"expression": {"all": leaves}}, schema()
        )

    values = list(range(101))
    with pytest.raises(ValueError, match="one hundred"):
        validate_rule_configuration(
            "custom",
            {"expression": {"column": "id", "op": "in", "value": values}},
            schema(),
        )


def test_custom_dsl_accepts_limit_values_and_rejects_bad_operands_and_fields() -> None:
    leaves = [
        {"column": "id", "op": "eq", "value": i}
        for i in range(CUSTOM_MAX_LEAF_CONDITIONS)
    ]
    assert validate_rule_configuration(
        "custom", {"expression": {"any": leaves}}, schema()
    )
    assert validate_rule_configuration(
        "custom",
        {
            "expression": {
                "column": "id",
                "op": "in",
                "value": list(range(100)),
            }
        },
        schema(),
    )

    with pytest.raises(ValueError, match="does not match"):
        validate_rule_configuration(
            "custom",
            {"expression": {"column": "id", "op": "eq", "value": "1"}},
            schema(),
        )
    with pytest.raises(ValueError, match="unknown fields"):
        validate_rule_configuration(
            "custom",
            {
                "expression": {
                    "column": "id",
                    "op": "eq",
                    "value": 1,
                    "unexpected": True,
                }
            },
            schema(),
        )
    with pytest.raises(ValueError):
        validate_rule_configuration(
            "custom",
            {"condition": {"column": "id", "operator": "eq", "value": 1}},
            schema(),
        )


def test_referential_integrity_checks_positional_type_compatibility() -> None:
    target = schema(
        columns=[{"name": "source", "type": "string"}],
        primary_key=[],
        business_keys=[],
    )
    reference = schema(
        columns=[
            {"name": "key", "type": "integer", "required": True, "nullable": False}
        ],
        primary_key=["key"],
        business_keys=[],
    )
    with pytest.raises(ValueError, match="incompatible logical types"):
        validate_rule_configuration(
            "referential_integrity",
            {"columns": ["source"], "reference_columns": ["key"], "null_policy": "reject"},
            target,
            reference_dataset_id="other",
            reference_schema=reference,
        )


@pytest.mark.parametrize("future_policy", ["allow", "reject"])
def test_freshness_accepts_both_future_timestamp_policies(future_policy: str) -> None:
    validated = validate_rule_configuration(
        "freshness",
        {
            "column": "created",
            "maximum_age": 0.5,
            "unit": "days",
            "null_policy": "allow",
            "future_timestamp_policy": future_policy,
            "malformed_value_policy": "reject",
        },
        schema(),
    )
    assert validated["future_timestamp_policy"] == future_policy


def test_freshness_normalizes_aware_timestamps_and_rejects_naive_or_invalid_values() -> None:
    offset_time = validate_freshness_value("2025-01-01T10:00:00+02:00")
    utc_time = validate_freshness_value("2025-01-01T08:00:00Z")
    assert offset_time is not None
    assert utc_time is not None
    assert offset_time == utc_time
    assert offset_time.utcoffset().total_seconds() == 0
    assert validate_freshness_value("2025-01-01T08:00:00") is None
    assert validate_freshness_value("2025-01-01T08:00:00+14:00") is not None
    assert validate_freshness_value("2025-01-01T08:00:00+25:00") is None
    assert validate_freshness_value("2025-02-29T08:00:00Z") is None
    assert validate_freshness_value("yesterday") is None


def test_business_key_fingerprint_has_exact_prefix_and_stable_canonical_digest() -> None:
    first = canonical_business_key_fingerprint(["État", "Account"])
    second = canonical_business_key_fingerprint(["account", "e\u0301TAT"])
    canonical_json = json.dumps(
        {"columns": ["account", "état"], "null_policy": "reject"},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    expected = "business_key:v1:" + hashlib.sha256(
        canonical_json.encode("utf-8")
    ).hexdigest()

    assert first == second == expected
    assert re.fullmatch(r"business_key:v1:[0-9a-f]{64}", first)


def test_null_policy_changes_uniqueness_identity_and_fingerprint() -> None:
    assert canonical_uniqueness_identity(["id"], "reject") != canonical_uniqueness_identity(
        ["id"], "ignore"
    )
    assert canonical_business_key_fingerprint(
        ["id"], "reject"
    ) != canonical_business_key_fingerprint(["id"], "ignore")


def test_rule_version_response_reads_new_envelope_and_legacy_configuration() -> None:
    response_base = {
        "rule_version_id": "version-id",
        "rule_id": "rule-id",
        "version": 1,
        "severity": "error",
        "enabled": True,
        "created_at": "2025-01-01T00:00:00Z",
    }
    envelope = {
        "format_version": 1,
        "description_snapshot": "Snapshot description",
        "rule": {"columns": ["id"], "null_policy": "reject"},
    }
    new_response = RuleVersionResponse.model_validate(
        {**response_base, "configuration_json": envelope}
    )
    assert isinstance(new_response.configuration_json, RuleVersionConfigurationSnapshot)
    assert new_response.configuration_json.rule == envelope["rule"]
    assert new_response.configuration_json.description_snapshot == "Snapshot description"

    legacy_configuration = {"columns": ["id"], "null_policy": "reject"}
    legacy_response = RuleVersionResponse.model_validate(
        {**response_base, "configuration_json": legacy_configuration}
    )
    assert legacy_response.configuration_json == legacy_configuration


@pytest.mark.parametrize(
    "envelope",
    [
        {"description_snapshot": None, "rule": {}},
        {"format_version": 1, "rule": {}},
        {"format_version": 1, "description_snapshot": None},
        {"format_version": 2, "description_snapshot": None, "rule": {}},
        {"format_version": True, "description_snapshot": None, "rule": {}},
        {
            "format_version": 1,
            "description_snapshot": None,
            "rule": {},
            "unexpected": True,
        },
    ],
)
def test_rule_version_response_rejects_malformed_new_envelopes(
    envelope: dict[str, object],
) -> None:
    response_base = {
        "rule_version_id": "version-id",
        "rule_id": "rule-id",
        "version": 1,
        "severity": "error",
        "enabled": True,
        "created_at": "2025-01-01T00:00:00Z",
    }

    with pytest.raises(ValidationError):
        RuleVersionResponse.model_validate(
            {**response_base, "configuration_json": envelope}
        )


def test_rule_version_response_keeps_legacy_configuration_unchanged() -> None:
    legacy_configuration = {"columns": ["id"], "null_policy": "reject"}
    response = RuleVersionResponse.model_validate(
        {
            "rule_version_id": "version-id",
            "rule_id": "rule-id",
            "version": 1,
            "configuration_json": legacy_configuration,
            "severity": "error",
            "enabled": True,
            "created_at": "2025-01-01T00:00:00Z",
        }
    )

    assert response.configuration_json == legacy_configuration
    assert type(response.configuration_json) is dict


@pytest.mark.parametrize(
    ("system_managed", "system_key"),
    [
        (True, "system:business-key:v1:abc"),
        (False, None),
    ],
)
def test_rule_response_accepts_consistent_system_identity(
    system_managed: bool, system_key: str | None
) -> None:
    from app.schemas.rules import RuleResponse

    response = RuleResponse.model_validate(
        {
            "rule_id": "rule-id",
            "dataset_id": "dataset-id",
            "name": "Rule",
            "rule_type": "uniqueness",
            "description": None,
            "system_key": system_key,
            "system_managed": system_managed,
        }
    )
    assert response.system_key == system_key


@pytest.mark.parametrize("system_key", ["", "   "])
def test_rule_response_rejects_empty_or_whitespace_system_key(system_key: str) -> None:
    from app.schemas.rules import RuleResponse

    with pytest.raises(ValidationError):
        RuleResponse.model_validate(
            {
                "rule_id": "rule-id",
                "dataset_id": "dataset-id",
                "name": "Rule",
                "rule_type": "uniqueness",
                "description": None,
                "system_key": system_key,
                "system_managed": True,
            }
        )


@pytest.mark.parametrize(
    ("system_managed", "system_key"),
    [
        (True, None),
        (False, "system:business-key:v1:abc"),
    ],
)
def test_rule_response_rejects_inconsistent_system_identity(
    system_managed: bool, system_key: str | None
) -> None:
    from app.schemas.rules import RuleResponse

    with pytest.raises(ValidationError):
        RuleResponse.model_validate(
            {
                "rule_id": "rule-id",
                "dataset_id": "dataset-id",
                "name": "Rule",
                "rule_type": "uniqueness",
                "description": None,
                "system_key": system_key,
                "system_managed": system_managed,
            }
        )


def test_user_requests_reject_system_managed_fields() -> None:
    with pytest.raises(ValidationError):
        RuleIdentityCreate.model_validate(
            {"name": "system", "rule_type": "uniqueness", "system_key": "system:key"}
        )
    with pytest.raises(ValidationError):
        RuleVersionCreate.model_validate(
            {
                "configuration": {"columns": ["id"], "null_policy": "reject"},
                "severity": "error",
                "system_managed": True,
            }
        )
