"""Safe in-process evaluation of the six supported rule types."""

from dataclasses import dataclass, field
from datetime import date
import json
import math
import time
from typing import Any, Sequence

from app.schemas.datasets import DatasetSchemaDocument, normalize_column_name
from app.schemas.rules import validate_freshness_value


@dataclass(frozen=True)
class RuleSnapshot:
    """The immutable rule-version settings selected for one run."""

    rule_version_id: str
    rule_type: str
    configuration: dict[str, Any]
    severity: str
    blocks_record: bool
    reference_dataset_id: str | None


@dataclass(frozen=True)
class RecordCandidate:
    """A transformed record awaiting rule evaluation."""

    run_record_id: str
    payload: dict[str, Any]


@dataclass(frozen=True)
class ViolationDraft:
    """A record-level validation finding before database identifiers are assigned."""

    rule_version_id: str
    violation_key: str
    severity: str
    blocks_record: bool
    error_code: str
    field_name: str | None
    message: str


@dataclass(frozen=True)
class RuleEvaluationStats:
    """Aggregate counts stored in run_rule_results."""

    evaluated_count: int
    passed_count: int
    failed_count: int
    warning_count: int
    duration_ms: float = 0.0


@dataclass
class DatasetEvaluation:
    """All findings and statistics generated for one dataset snapshot."""

    violations_by_record: dict[str, list[ViolationDraft]] = field(default_factory=dict)
    stats_by_rule: dict[str, RuleEvaluationStats] = field(default_factory=dict)


def evaluate_dataset_rules(
    *,
    schema: DatasetSchemaDocument,
    records: Sequence[RecordCandidate],
    rules: Sequence[RuleSnapshot],
    reference_records: dict[str, Sequence[dict[str, Any]]],
    started_at: str,
) -> DatasetEvaluation:
    """Evaluate every active rule without dynamic code or SQL execution."""
    columns = {
        normalize_column_name(column.name): column.name for column in schema.columns
    }
    column_types = {
        normalize_column_name(column.name): column.type for column in schema.columns
    }
    evaluation = DatasetEvaluation(
        violations_by_record={record.run_record_id: [] for record in records}
    )
    for rule in rules:
        rule_started = time.perf_counter()
        per_record: dict[str, list[tuple[str, str | None, str]]] = {
            record.run_record_id: [] for record in records
        }
        config = rule.configuration
        if rule.rule_type == "completeness":
            _evaluate_completeness(rule, config, records, columns, per_record)
        elif rule.rule_type == "uniqueness":
            _evaluate_uniqueness(rule, config, records, columns, per_record)
        elif rule.rule_type == "referential_integrity":
            if rule.reference_dataset_id is None:
                raise ValueError("referential-integrity version has no reference dataset")
            targets = reference_records.get(rule.reference_dataset_id)
            if targets is None:
                raise ValueError(
                    f"no same-run or published reference records for "
                    f"{rule.reference_dataset_id}"
                )
            _evaluate_referential_integrity(
                rule, config, records, targets, columns, per_record
            )
        elif rule.rule_type == "range":
            _evaluate_range(rule, config, records, columns, per_record)
        elif rule.rule_type == "freshness":
            _evaluate_freshness(
                rule, config, records, columns, started_at, per_record
            )
        elif rule.rule_type == "custom":
            _evaluate_custom(
                rule, config, records, columns, column_types, per_record
            )
        else:
            raise ValueError(f"unsupported rule type: {rule.rule_type}")

        failed_records = 0
        warning_records = 0
        for record in records:
            failures = per_record[record.run_record_id]
            if failures:
                failed_records += 1
            for index, (error_code, field_name, message) in enumerate(failures):
                malformed_warning = (
                    rule.rule_type == "freshness"
                    and error_code == "FRESHNESS_MALFORMED"
                    and config["malformed_value_policy"] == "warn"
                )
                severity = "warning" if malformed_warning else rule.severity
                blocks_record = False if malformed_warning else rule.blocks_record
                if severity in {"info", "warning"}:
                    warning_records += 1
                evaluation.violations_by_record[record.run_record_id].append(
                    ViolationDraft(
                        rule_version_id=rule.rule_version_id,
                        violation_key=f"{rule.rule_version_id}:{index}",
                        severity=severity,
                        blocks_record=blocks_record,
                        error_code=error_code,
                        field_name=field_name,
                        message=message,
                    )
                )
        evaluation.stats_by_rule[rule.rule_version_id] = RuleEvaluationStats(
            evaluated_count=len(records),
            passed_count=len(records) - failed_records,
            failed_count=failed_records,
            warning_count=warning_records,
            duration_ms=(time.perf_counter() - rule_started) * 1000,
        )
    return evaluation


def _evaluate_completeness(
    rule: RuleSnapshot,
    config: dict[str, Any],
    records: Sequence[RecordCandidate],
    columns: dict[str, str],
    findings: dict[str, list[tuple[str, str | None, str]]],
) -> None:
    for record in records:
        for column_name in config["columns"]:
            canonical = columns[normalize_column_name(column_name)]
            missing = canonical not in record.payload
            is_null = record.payload.get(canonical) is None
            if missing or (config["treat_null_as_missing"] and is_null):
                _add_finding(
                    findings,
                    record.run_record_id,
                    "COMPLETENESS_VIOLATION",
                    canonical,
                    "A required value is missing.",
                )


def _evaluate_uniqueness(
    rule: RuleSnapshot,
    config: dict[str, Any],
    records: Sequence[RecordCandidate],
    columns: dict[str, str],
    findings: dict[str, list[tuple[str, str | None, str]]],
) -> None:
    names = [columns[normalize_column_name(name)] for name in config["columns"]]
    key_groups: dict[str, list[str]] = {}
    for record in records:
        values = [record.payload.get(name) for name in names]
        if any(value is None for value in values):
            if config["null_policy"] == "reject":
                _add_finding(
                    findings,
                    record.run_record_id,
                    "NULL_UNIQUENESS_VALUE",
                    ",".join(names),
                    "Uniqueness key contains a null or missing value.",
                )
            continue
        key = _canonical(values)
        key_groups.setdefault(key, []).append(record.run_record_id)
    for duplicate_ids in key_groups.values():
        if len(duplicate_ids) < 2:
            continue
        for record_id in duplicate_ids:
            _add_finding(
                findings,
                record_id,
                "DUPLICATE_VALUE",
                ",".join(names),
                "The uniqueness key occurs more than once in this run dataset.",
            )


def _evaluate_referential_integrity(
    rule: RuleSnapshot,
    config: dict[str, Any],
    records: Sequence[RecordCandidate],
    targets: Sequence[dict[str, Any]],
    columns: dict[str, str],
    findings: dict[str, list[tuple[str, str | None, str]]],
) -> None:
    source_names = [columns[normalize_column_name(name)] for name in config["columns"]]
    target_column_names = {
        normalize_column_name(name): name
        for target in targets
        for name in target
    }
    reference_names = [
        target_column_names.get(normalize_column_name(name), name)
        for name in config["reference_columns"]
    ]
    target_keys = {
        _canonical([target.get(name) for name in reference_names])
        for target in targets
        if all(target.get(name) is not None for name in reference_names)
    }
    for record in records:
        values = [record.payload.get(name) for name in source_names]
        if any(value is None for value in values):
            if config["null_policy"] == "reject":
                _add_finding(
                    findings,
                    record.run_record_id,
                    "NULL_REFERENCE_VALUE",
                    ",".join(source_names),
                    "Referential-integrity key contains a null or missing value.",
                )
            continue
        if _canonical(values) not in target_keys:
            _add_finding(
                findings,
                record.run_record_id,
                "REFERENCE_NOT_FOUND",
                ",".join(source_names),
                "No matching referenced key was found.",
            )


def _evaluate_range(
    rule: RuleSnapshot,
    config: dict[str, Any],
    records: Sequence[RecordCandidate],
    columns: dict[str, str],
    findings: dict[str, list[tuple[str, str | None, str]]],
) -> None:
    name = columns[normalize_column_name(config["column"])]
    minimum = (
        _comparable(config["minimum"], config["value_type"])
        if config.get("minimum") is not None
        else None
    )
    maximum = (
        _comparable(config["maximum"], config["value_type"])
        if config.get("maximum") is not None
        else None
    )
    for record in records:
        value = record.payload.get(name)
        if value is None:
            if config["null_policy"] == "reject":
                _add_finding(
                    findings,
                    record.run_record_id,
                    "RANGE_VALUE_MISSING",
                    name,
                    "Range value is missing or null.",
                )
            continue
        actual = _comparable(value, config["value_type"])
        below_minimum = minimum is not None and (
            actual < minimum
            or (actual == minimum and not config["inclusive_minimum"])
        )
        above_maximum = maximum is not None and (
            actual > maximum
            or (actual == maximum and not config["inclusive_maximum"])
        )
        if below_minimum or above_maximum:
            _add_finding(
                findings,
                record.run_record_id,
                "RANGE_VIOLATION",
                name,
                "Value is outside the configured range.",
            )


def _evaluate_freshness(
    rule: RuleSnapshot,
    config: dict[str, Any],
    records: Sequence[RecordCandidate],
    columns: dict[str, str],
    started_at: str,
    findings: dict[str, list[tuple[str, str | None, str]]],
) -> None:
    reference_time = validate_freshness_value(started_at)
    if reference_time is None:
        raise ValueError("persisted run_datasets.started_at is not timezone-aware ISO-8601")
    name = columns[normalize_column_name(config["column"])]
    age_seconds = config["maximum_age"] * {
        "seconds": 1,
        "minutes": 60,
        "hours": 3600,
        "days": 86400,
    }[config["unit"]]
    for record in records:
        raw_value = record.payload.get(name)
        if raw_value is None:
            if config["null_policy"] == "reject":
                _add_finding(
                    findings,
                    record.run_record_id,
                    "FRESHNESS_VALUE_MISSING",
                    name,
                    "Freshness value is missing or null.",
                )
            continue
        parsed = validate_freshness_value(raw_value)
        if parsed is None:
            if config["malformed_value_policy"] == "warn":
                findings[record.run_record_id].append(
                    (
                        "FRESHNESS_MALFORMED",
                        name,
                        "Freshness value is malformed or lacks a timezone.",
                    )
                )
            else:
                _add_finding(
                    findings,
                    record.run_record_id,
                    "FRESHNESS_MALFORMED",
                    name,
                    "Freshness value is malformed or lacks a timezone.",
                )
            continue
        difference = (reference_time - parsed).total_seconds()
        if difference < 0 and config["future_timestamp_policy"] == "reject":
            _add_finding(
                findings,
                record.run_record_id,
                "FRESHNESS_FUTURE",
                name,
                "Freshness value is in the future.",
            )
        elif difference > age_seconds:
            _add_finding(
                findings,
                record.run_record_id,
                "FRESHNESS_EXPIRED",
                name,
                "Freshness value exceeds maximum_age.",
            )


def _evaluate_custom(
    rule: RuleSnapshot,
    config: dict[str, Any],
    records: Sequence[RecordCandidate],
    columns: dict[str, str],
    column_types: dict[str, str],
    findings: dict[str, list[tuple[str, str | None, str]]],
) -> None:
    expression = config["expression"]
    for record in records:
        if not _evaluate_expression(
            expression, record.payload, columns, column_types
        ):
            _add_finding(
                findings,
                record.run_record_id,
                "CUSTOM_EXPRESSION_FALSE",
                None,
                "Custom expression evaluated to false.",
            )


def _evaluate_expression(
    expression: dict[str, Any],
    payload: dict[str, Any],
    columns: dict[str, str],
    column_types: dict[str, str],
) -> bool:
    if "all" in expression:
        return all(
            _evaluate_expression(child, payload, columns, column_types)
            for child in expression["all"]
        )
    if "any" in expression:
        return any(
            _evaluate_expression(child, payload, columns, column_types)
            for child in expression["any"]
        )

    normalized_name = normalize_column_name(expression["column"])
    name = columns[normalized_name]
    actual = payload.get(name)
    operator = expression["op"]
    if operator == "is_null":
        return actual is None
    if operator == "is_not_null":
        return actual is not None
    expected = expression["value"]
    logical_type = column_types[normalized_name]
    if logical_type == "datetime":
        actual = validate_freshness_value(actual) if actual is not None else None
        if operator in {"in", "not_in"}:
            expected = [validate_freshness_value(value) for value in expected]
        else:
            expected = validate_freshness_value(expected)
    elif logical_type == "date":
        actual = date.fromisoformat(actual) if actual is not None else None
        if operator in {"in", "not_in"}:
            expected = [date.fromisoformat(value) for value in expected]
        else:
            expected = date.fromisoformat(expected)
    if operator == "eq":
        return actual == expected
    if operator == "ne":
        return actual != expected
    if operator == "in":
        return actual in expected
    if operator == "not_in":
        return actual not in expected
    if operator == "contains":
        return actual is not None and expected in actual
    if operator == "starts_with":
        return actual is not None and actual.startswith(expected)
    if operator == "ends_with":
        return actual is not None and actual.endswith(expected)
    if actual is None:
        return False
    if operator == "gt":
        return actual > expected
    if operator == "gte":
        return actual >= expected
    if operator == "lt":
        return actual < expected
    if operator == "lte":
        return actual <= expected
    raise ValueError(f"unsupported custom operator: {operator}")


def _add_finding(
    findings: dict[str, list[tuple[str, str | None, str]]],
    record_id: str,
    error_code: str,
    field_name: str | None,
    message: str,
) -> None:
    findings[record_id].append((error_code, field_name, message))


def _canonical(value: object) -> str:
    def normalize(item: object) -> object:
        if type(item) is float and math.isfinite(item) and item.is_integer():
            return int(item)
        if isinstance(item, list):
            return [normalize(child) for child in item]
        if isinstance(item, dict):
            return {key: normalize(child) for key, child in item.items()}
        return item

    return json.dumps(
        normalize(value), ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )


def _comparable(value: object, value_type: str) -> object:
    if value_type == "integer":
        if type(value) is not int:
            raise ValueError("range integer value is not normalized")
        return value
    if value_type == "number":
        if type(value) not in (int, float) or (
            type(value) is float and not math.isfinite(value)
        ):
            raise ValueError("range number value is not finite and normalized")
        return value
    if value_type == "date":
        if type(value) is not str:
            raise ValueError("range date value is not normalized")
        return date.fromisoformat(value)
    if value_type == "datetime":
        parsed = validate_freshness_value(value)
        if parsed is None:
            raise ValueError("range datetime value is not timezone-aware")
        return parsed
    raise ValueError(f"unsupported range value type: {value_type}")
