"""Execution semantics for all supported rule configuration types."""

import pytest

from app.schemas.datasets import DatasetSchemaDocument
from app.validation.engine import (
    RecordCandidate,
    RuleSnapshot,
    evaluate_dataset_rules,
)


STARTED_AT = "2026-01-01T12:00:00Z"


def _schema() -> DatasetSchemaDocument:
    return DatasetSchemaDocument.model_validate(
        {
            "format_version": 1,
            "columns": [
                {"name": "id", "type": "integer"},
                {"name": "name", "type": "string"},
                {"name": "quantity", "type": "integer"},
                {"name": "observed", "type": "datetime"},
                {"name": "parent_id", "type": "integer"},
                {"name": "parent_name", "type": "string"},
            ],
        }
    )


def _rule(
    rule_type: str,
    configuration: dict[str, object],
    *,
    version_id: str = "version-1",
    severity: str = "error",
    blocks_record: bool = True,
    reference_dataset_id: str | None = None,
) -> RuleSnapshot:
    return RuleSnapshot(
        rule_version_id=version_id,
        rule_type=rule_type,
        configuration=configuration,
        severity=severity,
        blocks_record=blocks_record,
        reference_dataset_id=reference_dataset_id,
    )


def _record(record_id: str = "record-1", **payload: object) -> RecordCandidate:
    return RecordCandidate(record_id, payload)


def test_all_six_rule_types_evaluate_valid_records() -> None:
    rules = [
        _rule(
            "completeness",
            {"columns": ["name"], "treat_null_as_missing": True},
            version_id="complete",
        ),
        _rule(
            "uniqueness",
            {"columns": ["id"], "null_policy": "reject"},
            version_id="unique",
        ),
        _rule(
            "referential_integrity",
            {
                "columns": ["parent_id", "parent_name"],
                "reference_columns": ["id", "name"],
                "null_policy": "reject",
            },
            version_id="reference",
            reference_dataset_id="parents",
        ),
        _rule(
            "range",
            {
                "column": "quantity",
                "value_type": "integer",
                "minimum": 1,
                "maximum": 10,
                "inclusive_minimum": True,
                "inclusive_maximum": True,
                "null_policy": "reject",
            },
            version_id="range",
        ),
        _rule(
            "freshness",
            {
                "column": "observed",
                "maximum_age": 1,
                "unit": "hours",
                "null_policy": "reject",
                "future_timestamp_policy": "reject",
                "malformed_value_policy": "reject",
            },
            version_id="freshness",
        ),
        _rule(
            "custom",
            {
                "expression": {
                    "all": [
                        {"column": "quantity", "op": "gte", "value": 1},
                        {
                            "any": [
                                {"column": "name", "op": "eq", "value": "A"},
                                {"column": "name", "op": "eq", "value": "B"},
                            ]
                        },
                    ]
                }
            },
            version_id="custom",
        ),
    ]
    evaluation = evaluate_dataset_rules(
        schema=_schema(),
        records=[
            _record(
                id=1,
                name="A",
                quantity=5,
                observed="2026-01-01T11:30:00Z",
                parent_id=9,
                parent_name="Parent",
            )
        ],
        rules=rules,
        reference_records={"parents": [{"id": 9.0, "name": "Parent"}]},
        started_at=STARTED_AT,
    )

    assert evaluation.violations_by_record["record-1"] == []
    assert set(evaluation.stats_by_rule) == {
        "complete",
        "unique",
        "reference",
        "range",
        "freshness",
        "custom",
    }
    assert all(stats.passed_count == 1 for stats in evaluation.stats_by_rule.values())


def test_uniqueness_detects_all_duplicate_rows_and_null_policy() -> None:
    evaluation = evaluate_dataset_rules(
        schema=_schema(),
        records=[
            _record("first", id=1),
            _record("second", id=1),
            _record("null", id=None),
        ],
        rules=[
            _rule(
                "uniqueness",
                {"columns": ["id"], "null_policy": "reject"},
            )
        ],
        reference_records={},
        started_at=STARTED_AT,
    )

    assert [
        finding.error_code
        for finding in evaluation.violations_by_record["first"]
    ] == ["DUPLICATE_VALUE"]
    assert [
        finding.error_code
        for finding in evaluation.violations_by_record["second"]
    ] == ["DUPLICATE_VALUE"]
    assert [
        finding.error_code
        for finding in evaluation.violations_by_record["null"]
    ] == ["NULL_UNIQUENESS_VALUE"]


@pytest.mark.parametrize(
    ("policy", "expected_code"),
    [("allow", None), ("reject", "NULL_REFERENCE_VALUE")],
)
def test_referential_integrity_pairs_composite_columns_by_position(
    policy: str, expected_code: str | None
) -> None:
    evaluation = evaluate_dataset_rules(
        schema=_schema(),
        records=[_record(parent_id=9, parent_name="Wrong order")],
        rules=[
            _rule(
                "referential_integrity",
                {
                    "columns": ["parent_id", "parent_name"],
                    "reference_columns": ["id", "name"],
                    "null_policy": policy,
                },
                reference_dataset_id="parents",
            )
        ],
        reference_records={
            "parents": [{"id": 9, "name": "Correct"}]
        },
        started_at=STARTED_AT,
    )
    findings = evaluation.violations_by_record["record-1"]
    assert [finding.error_code for finding in findings] == [
        "REFERENCE_NOT_FOUND"
    ]

    null_evaluation = evaluate_dataset_rules(
        schema=_schema(),
        records=[_record(parent_id=None, parent_name="Correct")],
        rules=[
            _rule(
                "referential_integrity",
                {
                    "columns": ["parent_id", "parent_name"],
                    "reference_columns": ["id", "name"],
                    "null_policy": policy,
                },
                reference_dataset_id="parents",
            )
        ],
        reference_records={"parents": [{"id": 9, "name": "Correct"}]},
        started_at=STARTED_AT,
    )
    assert [
        finding.error_code
        for finding in null_evaluation.violations_by_record["record-1"]
    ] == ([] if expected_code is None else [expected_code])


def test_range_bounds_and_nonblocking_information() -> None:
    evaluation = evaluate_dataset_rules(
        schema=_schema(),
        records=[_record(quantity=0)],
        rules=[
            _rule(
                "range",
                {
                    "column": "quantity",
                    "value_type": "integer",
                    "minimum": 1,
                    "inclusive_minimum": False,
                    "null_policy": "reject",
                },
                severity="info",
                blocks_record=False,
            )
        ],
        reference_records={},
        started_at=STARTED_AT,
    )
    finding = evaluation.violations_by_record["record-1"][0]
    assert finding.error_code == "RANGE_VIOLATION"
    assert finding.severity == "info"
    assert finding.blocks_record is False


@pytest.mark.parametrize(
    ("value", "future_policy", "malformed_policy", "expected"),
    [
        ("2026-01-01T13:00:00Z", "allow", "reject", None),
        ("2026-01-01T13:00:00Z", "reject", "reject", "FRESHNESS_FUTURE"),
        ("not-a-date", "reject", "warn", "FRESHNESS_MALFORMED"),
    ],
)
def test_freshness_policies_use_aware_values_and_nonblocking_warn(
    value: str, future_policy: str, malformed_policy: str, expected: str | None
) -> None:
    evaluation = evaluate_dataset_rules(
        schema=_schema(),
        records=[_record(observed=value)],
        rules=[
            _rule(
                "freshness",
                {
                    "column": "observed",
                    "maximum_age": 2,
                    "unit": "hours",
                    "null_policy": "reject",
                    "future_timestamp_policy": future_policy,
                    "malformed_value_policy": malformed_policy,
                },
            )
        ],
        reference_records={},
        started_at=STARTED_AT,
    )
    findings = evaluation.violations_by_record["record-1"]
    assert [finding.error_code for finding in findings] == (
        [] if expected is None else [expected]
    )
    if expected == "FRESHNESS_MALFORMED":
        assert findings[0].severity == "warning"
        assert findings[0].blocks_record is False


@pytest.mark.parametrize(
    ("null_policy", "expected"),
    [("allow", []), ("reject", ["FRESHNESS_VALUE_MISSING"])],
)
def test_freshness_null_policy_is_separate_from_malformed_policy(
    null_policy: str, expected: list[str]
) -> None:
    evaluation = evaluate_dataset_rules(
        schema=_schema(),
        records=[_record(observed=None)],
        rules=[
            _rule(
                "freshness",
                {
                    "column": "observed",
                    "maximum_age": 2,
                    "unit": "hours",
                    "null_policy": null_policy,
                    "future_timestamp_policy": "reject",
                    "malformed_value_policy": "warn",
                },
            )
        ],
        reference_records={},
        started_at=STARTED_AT,
    )

    assert [
        finding.error_code
        for finding in evaluation.violations_by_record["record-1"]
    ] == expected


def test_unknown_evaluator_rule_type_is_an_explicit_failure() -> None:
    with pytest.raises(ValueError, match="unsupported rule type"):
        evaluate_dataset_rules(
            schema=_schema(),
            records=[],
            rules=[_rule("unknown", {})],
            reference_records={},
            started_at=STARTED_AT,
        )


def test_custom_datetime_comparison_normalizes_timezone_offsets() -> None:
    evaluation = evaluate_dataset_rules(
        schema=_schema(),
        records=[_record(observed="2026-01-01T12:00:00Z")],
        rules=[
            _rule(
                "custom",
                {
                    "expression": {
                        "column": "observed",
                        "op": "eq",
                        "value": "2026-01-01T13:00:00+01:00",
                    }
                },
            )
        ],
        reference_records={},
        started_at=STARTED_AT,
    )

    assert evaluation.violations_by_record["record-1"] == []
