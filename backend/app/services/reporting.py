"""Parameterized read-only queries over immutable run snapshots and results."""

import json
import sqlite3
from pathlib import Path
from typing import Any

from app.database.connection import connect_database


class ReportNotFoundError(LookupError):
    """Raised when a requested run, dataset, or rule does not exist."""


def get_overview(database_path: str | Path) -> dict[str, Any]:
    """Return exact workspace totals and a bounded list of recent runs."""
    connection = connect_database(database_path)
    try:
        counts = connection.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM datasets) AS dataset_count,
                (SELECT COUNT(*) FROM validation_rules) AS rule_count,
                (SELECT COUNT(*) FROM pipeline_runs) AS run_count,
                (SELECT COUNT(*) FROM pipeline_runs WHERE status = 'succeeded')
                    AS succeeded_runs,
                (SELECT COUNT(*) FROM pipeline_runs WHERE status = 'failed')
                    AS failed_runs,
                (SELECT COUNT(*) FROM pipeline_runs WHERE status = 'cancelled')
                    AS cancelled_runs
            """
        ).fetchone()
        totals = connection.execute(
            """
            SELECT COALESCE(SUM(reconciliation.input_records), 0) AS input_records,
                   COALESCE(SUM(reconciliation.clean_records), 0) AS clean_records,
                   COALESCE(SUM(reconciliation.quarantined_records), 0)
                       AS quarantined_records
            FROM run_dataset_reconciliations AS reconciliation
            JOIN run_datasets AS participant
              ON participant.run_dataset_id = reconciliation.run_dataset_id
            JOIN pipeline_runs AS pipeline ON pipeline.run_id = participant.run_id
            WHERE pipeline.status = 'succeeded'
            """
        ).fetchone()
        severity_rows = connection.execute(
            """
            SELECT violation.severity, COUNT(*) AS count
            FROM record_violations AS violation
            JOIN run_records AS record ON record.run_record_id = violation.run_record_id
            JOIN run_datasets AS participant
              ON participant.run_dataset_id = record.run_dataset_id
            JOIN pipeline_runs AS pipeline ON pipeline.run_id = participant.run_id
            WHERE pipeline.status = 'succeeded'
            GROUP BY violation.severity
            """
        ).fetchall()
        severity = {"info": 0, "warning": 0, "error": 0}
        severity.update({row["severity"]: row["count"] for row in severity_rows})
        recent = connection.execute(
            """
            SELECT run_id, status, created_at, started_at, ended_at, error_code
            FROM pipeline_runs
            ORDER BY created_at DESC, run_id DESC
            LIMIT 10
            """
        ).fetchall()
        return {
            **dict(counts),
            **dict(totals),
            "quality_pass_percentage": _percentage(
                totals["clean_records"], totals["input_records"]
            ),
            "violations_by_severity": severity,
            "recent_runs": [dict(row) for row in recent],
        }
    finally:
        connection.close()


def get_run_metrics(database_path: str | Path, run_id: str) -> dict[str, Any]:
    connection = connect_database(database_path)
    try:
        _require_run(connection, run_id)
        datasets = _run_datasets(connection, run_id)
        severity = _violations_by_severity(connection, run_id)
        rules = _run_rules(connection, run_id)
        input_count = sum(item["input_records"] for item in datasets)
        clean_count = sum(item["clean_records"] for item in datasets)
        return {
            "run_id": run_id,
            "status": _run_status(connection, run_id),
            "input_records": input_count,
            "clean_records": clean_count,
            "quarantined_records": sum(
                item["quarantined_records"] for item in datasets
            ),
            "explicitly_accounted_records": sum(
                item["explicitly_accounted_records"] for item in datasets
            ),
            "passed_records": clean_count,
            "failed_records": sum(
                item["quarantined_records"] for item in datasets
            ),
            "total_violations": sum(severity.values()),
            "violations_by_severity": severity,
            "violations_by_rule": _violations_by_rule(connection, run_id),
            "quality_pass_percentage": _percentage(clean_count, input_count),
            "rule_execution_duration_ms": sum(
                item["duration_ms"] for item in rules
            ),
            "dataset_processing_duration_ms": sum(
                item["processing_duration_ms"] for item in datasets
            ),
            "source_files": sum(item["source_files"] for item in datasets),
            "source_records": input_count,
            "target_records": sum(
                item["clean_records"] for item in datasets
                if item["status"] == "succeeded"
            ),
            "datasets": datasets,
            "rules": rules,
        }
    finally:
        connection.close()


def get_run_results(
    database_path: str | Path, run_id: str, *, limit: int, offset: int
) -> dict[str, Any]:
    connection = connect_database(database_path)
    try:
        _require_run(connection, run_id)
        total = connection.execute(
            """
            SELECT COUNT(*)
            FROM record_violations AS violation
            JOIN run_records AS record
              ON record.run_record_id = violation.run_record_id
            JOIN run_datasets AS participant
              ON participant.run_dataset_id = record.run_dataset_id
            WHERE participant.run_id = ?
            """,
            (run_id,),
        ).fetchone()[0]
        violations = connection.execute(
            """
            SELECT violation.violation_id, participant.dataset_id,
                   dataset.dataset_name, record.run_record_id,
                   record.source_record_id, record.source_file_id,
                   source_file.original_name AS source_file_name,
                   record.source_row_number, violation.rule_version_id,
                   rule.rule_id, rule.rule_name, version.version AS rule_version,
                   violation.severity, violation.blocks_record,
                   violation.error_code, violation.field_name,
                   violation.message, violation.created_at
            FROM record_violations AS violation
            JOIN run_records AS record
              ON record.run_record_id = violation.run_record_id
            JOIN run_datasets AS participant
              ON participant.run_dataset_id = record.run_dataset_id
            JOIN datasets AS dataset
              ON dataset.dataset_id = participant.dataset_id
            JOIN source_files AS source_file
              ON source_file.source_file_id = record.source_file_id
            JOIN rule_versions AS version
              ON version.rule_version_id = violation.rule_version_id
            JOIN validation_rules AS rule
              ON rule.rule_id = version.rule_id
            WHERE participant.run_id = ?
            ORDER BY participant.dataset_id, record.source_file_id,
                     record.source_row_number, violation.violation_id
            LIMIT ? OFFSET ?
            """,
            (run_id, limit, offset),
        ).fetchall()
        return {
            "run_id": run_id,
            "rule_results": _run_rules(connection, run_id),
            "violations": [dict(row) for row in violations],
            "total_violations": total,
            "limit": limit,
            "offset": offset,
        }
    finally:
        connection.close()


def get_run_reconciliation(
    database_path: str | Path, run_id: str
) -> dict[str, Any]:
    connection = connect_database(database_path)
    try:
        _require_run(connection, run_id)
        rows = connection.execute(
            """
            SELECT participant.run_dataset_id, participant.dataset_id,
                   dataset.dataset_name, participant.status,
                   reconciliation.input_records,
                   reconciliation.clean_records,
                   reconciliation.quarantined_records,
                   reconciliation.explicitly_accounted_records,
                   reconciliation.exclusions_json,
                   reconciliation.reconciled_at
            FROM run_datasets AS participant
            JOIN datasets AS dataset
              ON dataset.dataset_id = participant.dataset_id
            LEFT JOIN run_dataset_reconciliations AS reconciliation
              ON reconciliation.run_dataset_id = participant.run_dataset_id
             AND reconciliation.dataset_id = participant.dataset_id
            WHERE participant.run_id = ?
            ORDER BY dataset.dataset_name, participant.dataset_id
            """,
            (run_id,),
        ).fetchall()
        datasets = [
            {
                **{key: row[key] for key in row.keys() if key != "exclusions_json"},
                "reconciled": row["input_records"] is not None,
                "exclusions": json.loads(row["exclusions_json"] or "[]"),
            }
            for row in rows
        ]
        return {
            "run_id": run_id,
            "status": _run_status(connection, run_id),
            "reconciled": bool(datasets) and all(
                item["reconciled"] for item in datasets
            ),
            "input_records": sum(item["input_records"] or 0 for item in datasets),
            "clean_records": sum(item["clean_records"] or 0 for item in datasets),
            "quarantined_records": sum(
                item["quarantined_records"] or 0 for item in datasets
            ),
            "explicitly_accounted_records": sum(
                item["explicitly_accounted_records"] or 0 for item in datasets
            ),
            "datasets": datasets,
        }
    finally:
        connection.close()


def get_dataset_quality_summary(
    database_path: str | Path, dataset_id: str
) -> dict[str, Any]:
    connection = connect_database(database_path)
    try:
        dataset = _require_dataset(connection, dataset_id)
        rows = connection.execute(
            """
            SELECT run_dataset.run_id, run_dataset.status,
                   COALESCE(reconciliation.input_records, source_count.record_count, 0)
                       AS input_records,
                   COALESCE(reconciliation.clean_records, 0) AS clean_records,
                   COALESCE(reconciliation.quarantined_records, 0)
                       AS quarantined_records,
                   COALESCE(reconciliation.explicitly_accounted_records, 0)
                       AS explicitly_accounted_records,
                   run_dataset.started_at, run_dataset.ended_at
            FROM run_datasets AS run_dataset
            LEFT JOIN run_dataset_reconciliations AS reconciliation
              ON reconciliation.run_dataset_id = run_dataset.run_dataset_id
            LEFT JOIN (
                SELECT run_dataset_id, COUNT(*) AS record_count
                FROM run_records
                GROUP BY run_dataset_id
            ) AS source_count
              ON source_count.run_dataset_id = run_dataset.run_dataset_id
            WHERE run_dataset.dataset_id = ?
            ORDER BY run_dataset.started_at DESC, run_dataset.run_id DESC
            """,
            (dataset_id,),
        ).fetchall()
        successful = [row for row in rows if row["status"] == "succeeded"]
        input_count = sum(row["input_records"] for row in successful)
        clean_count = sum(row["clean_records"] for row in successful)
        severity = _dataset_violations_by_severity(connection, dataset_id)
        return {
            "dataset_id": dataset_id,
            "dataset_name": dataset["dataset_name"],
            "total_runs": len(rows),
            "successful_runs": len(successful),
            "failed_runs": sum(row["status"] == "failed" for row in rows),
            "cancelled_runs": sum(row["status"] == "cancelled" for row in rows),
            "input_records": input_count,
            "clean_records": clean_count,
            "quarantined_records": sum(
                row["quarantined_records"] for row in successful
            ),
            "explicitly_accounted_records": sum(
                row["explicitly_accounted_records"] for row in successful
            ),
            "total_violations": sum(severity.values()),
            "violations_by_severity": severity,
            "quality_pass_percentage": _percentage(clean_count, input_count),
            "latest_run": _dataset_run_summary(rows[0]) if rows else None,
            "quality_trend": [
                {
                    "run_id": row["run_id"],
                    "status": row["status"],
                    "quality_pass_percentage": _percentage(
                        row["clean_records"], row["input_records"]
                    ),
                    "input_records": row["input_records"],
                    "clean_records": row["clean_records"],
                    "quarantined_records": row["quarantined_records"],
                }
                for row in rows
            ],
        }
    finally:
        connection.close()


def get_dataset_history(
    database_path: str | Path,
    dataset_id: str,
    *,
    limit: int,
    offset: int,
    run_status: str | None,
) -> dict[str, Any]:
    connection = connect_database(database_path)
    try:
        dataset = _require_dataset(connection, dataset_id)
        query = """
            SELECT run_dataset.run_id, run_dataset.run_dataset_id,
                   pipeline.status, pipeline.created_at, pipeline.started_at,
                   pipeline.ended_at, pipeline.error_code,
                   reconciliation.input_records, reconciliation.clean_records,
                   reconciliation.quarantined_records,
                   reconciliation.explicitly_accounted_records,
                   publication.published_at
            FROM run_datasets AS run_dataset
            JOIN pipeline_runs AS pipeline ON pipeline.run_id = run_dataset.run_id
            LEFT JOIN run_dataset_reconciliations AS reconciliation
              ON reconciliation.run_dataset_id = run_dataset.run_dataset_id
            LEFT JOIN publication_history AS publication
              ON publication.run_dataset_id = run_dataset.run_dataset_id
            WHERE run_dataset.dataset_id = ?
        """
        parameters: list[object] = [dataset_id]
        if run_status is not None:
            query += " AND pipeline.status = ?"
            parameters.append(run_status)
        count_query = f"SELECT COUNT(*) FROM ({query})"
        total = connection.execute(count_query, parameters).fetchone()[0]
        query += " ORDER BY pipeline.created_at DESC, pipeline.run_id DESC LIMIT ? OFFSET ?"
        rows = connection.execute(query, [*parameters, limit, offset]).fetchall()
        return {
            "dataset_id": dataset_id,
            "dataset_name": dataset["dataset_name"],
            "runs": [dict(row) for row in rows],
            "total": total,
            "limit": limit,
            "offset": offset,
        }
    finally:
        connection.close()


def get_dataset_rule_history(
    database_path: str | Path,
    dataset_id: str,
    rule_id: str,
    *,
    limit: int,
    offset: int,
) -> dict[str, Any]:
    connection = connect_database(database_path)
    try:
        dataset = _require_dataset(connection, dataset_id)
        rule = connection.execute(
            """
            SELECT rule_id, rule_name, rule_type
            FROM validation_rules WHERE rule_id = ? AND dataset_id = ?
            """,
            (rule_id, dataset_id),
        ).fetchone()
        if rule is None:
            raise ReportNotFoundError(rule_id)
        total = connection.execute(
            """
            SELECT COUNT(*)
            FROM run_rule_results AS result
            JOIN run_datasets AS participant
              ON participant.run_dataset_id = result.run_dataset_id
            WHERE participant.dataset_id = ? AND result.rule_version_id IN (
                SELECT rule_version_id FROM rule_versions WHERE rule_id = ?
            )
            """,
            (dataset_id, rule_id),
        ).fetchone()[0]
        rows = connection.execute(
            """
            SELECT pipeline.run_id, pipeline.status AS run_status,
                   pipeline.created_at AS run_created_at, version.version,
                   result.rule_version_id, version.configuration_json,
                   version.severity, version.enabled, result.evaluated_count,
                   result.passed_count, result.failed_count,
                   result.warning_count, result.duration_ms
            FROM run_rule_results AS result
            JOIN run_datasets AS participant
              ON participant.run_dataset_id = result.run_dataset_id
            JOIN pipeline_runs AS pipeline ON pipeline.run_id = participant.run_id
            JOIN rule_versions AS version
              ON version.rule_version_id = result.rule_version_id
            WHERE participant.dataset_id = ? AND version.rule_id = ?
            ORDER BY pipeline.created_at DESC, version.version DESC
            LIMIT ? OFFSET ?
            """,
            (dataset_id, rule_id, limit, offset),
        ).fetchall()
        return {
            "dataset_id": dataset_id,
            "dataset_name": dataset["dataset_name"],
            "rule": dict(rule),
            "history": [
                {
                    **{key: row[key] for key in row.keys() if key != "configuration_json"},
                    "configuration": json.loads(row["configuration_json"]),
                }
                for row in rows
            ],
            "total": total,
            "limit": limit,
            "offset": offset,
        }
    finally:
        connection.close()


def _run_datasets(connection: sqlite3.Connection, run_id: str) -> list[dict[str, Any]]:
    rows = connection.execute(
        """
        SELECT participant.run_dataset_id, participant.dataset_id,
               dataset.dataset_name, participant.status,
               COALESCE(
                   reconciliation.input_records,
                   source_count.record_count,
                   participant.input_count
               )
                   AS input_records,
               COALESCE(reconciliation.clean_records, participant.valid_count)
                   AS clean_records,
               COALESCE(reconciliation.quarantined_records, participant.rejected_count)
                   AS quarantined_records,
               COALESCE(reconciliation.explicitly_accounted_records, 0)
                   AS explicitly_accounted_records,
               (SELECT COUNT(*) FROM source_files AS source_file
                WHERE source_file.run_dataset_id = participant.run_dataset_id)
                   AS source_files,
               participant.started_at, participant.ended_at,
               CASE WHEN participant.started_at IS NOT NULL
                          AND participant.ended_at IS NOT NULL
                    THEN MAX(0, (julianday(participant.ended_at)
                                 - julianday(participant.started_at)) * 86400000)
                    ELSE 0 END AS processing_duration_ms
        FROM run_datasets AS participant
        JOIN datasets AS dataset ON dataset.dataset_id = participant.dataset_id
        LEFT JOIN run_dataset_reconciliations AS reconciliation
          ON reconciliation.run_dataset_id = participant.run_dataset_id
        LEFT JOIN (
            SELECT run_dataset_id, COUNT(*) AS record_count
            FROM run_records
            GROUP BY run_dataset_id
        ) AS source_count
          ON source_count.run_dataset_id = participant.run_dataset_id
        WHERE participant.run_id = ?
        ORDER BY participant.dataset_id
        """,
        (run_id,),
    ).fetchall()
    return [dict(row) for row in rows]


def _run_rules(connection: sqlite3.Connection, run_id: str) -> list[dict[str, Any]]:
    rows = connection.execute(
        """
        SELECT participant.dataset_id, dataset.dataset_name, rule.rule_id,
               rule.rule_name, rule.rule_type, result.rule_version_id,
               version.version, version.severity, version.enabled,
               result.evaluated_count, result.passed_count, result.failed_count,
               result.warning_count, result.duration_ms
        FROM run_rule_results AS result
        JOIN run_datasets AS participant
          ON participant.run_dataset_id = result.run_dataset_id
        JOIN datasets AS dataset ON dataset.dataset_id = participant.dataset_id
        JOIN rule_versions AS version
          ON version.rule_version_id = result.rule_version_id
        JOIN validation_rules AS rule ON rule.rule_id = version.rule_id
        WHERE participant.run_id = ?
        ORDER BY participant.dataset_id, rule.rule_name, version.version
        """,
        (run_id,),
    ).fetchall()
    return [dict(row) for row in rows]


def _violations_by_severity(
    connection: sqlite3.Connection, run_id: str
) -> dict[str, int]:
    rows = connection.execute(
        """
        SELECT violation.severity, COUNT(*) AS count
        FROM record_violations AS violation
        JOIN run_records AS record ON record.run_record_id = violation.run_record_id
        JOIN run_datasets AS participant
          ON participant.run_dataset_id = record.run_dataset_id
        WHERE participant.run_id = ?
        GROUP BY violation.severity
        """,
        (run_id,),
    ).fetchall()
    counts = {"info": 0, "warning": 0, "error": 0}
    counts.update({row["severity"]: row["count"] for row in rows})
    return counts


def _dataset_violations_by_severity(
    connection: sqlite3.Connection, dataset_id: str
) -> dict[str, int]:
    rows = connection.execute(
        """
        SELECT violation.severity, COUNT(*) AS count
        FROM record_violations AS violation
        JOIN run_records AS record ON record.run_record_id = violation.run_record_id
        JOIN run_datasets AS participant
          ON participant.run_dataset_id = record.run_dataset_id
        JOIN pipeline_runs AS pipeline ON pipeline.run_id = participant.run_id
        WHERE participant.dataset_id = ? AND pipeline.status = 'succeeded'
        GROUP BY violation.severity
        """,
        (dataset_id,),
    ).fetchall()
    counts = {"info": 0, "warning": 0, "error": 0}
    counts.update({row["severity"]: row["count"] for row in rows})
    return counts


def _violations_by_rule(
    connection: sqlite3.Connection, run_id: str
) -> list[dict[str, Any]]:
    rows = connection.execute(
        """
        SELECT rule.rule_id, rule.rule_name, rule.rule_type,
               violation.rule_version_id, version.version, violation.severity,
               COUNT(*) AS violation_count
        FROM record_violations AS violation
        JOIN rule_versions AS version
          ON version.rule_version_id = violation.rule_version_id
        JOIN validation_rules AS rule ON rule.rule_id = version.rule_id
        JOIN run_records AS record ON record.run_record_id = violation.run_record_id
        JOIN run_datasets AS participant
          ON participant.run_dataset_id = record.run_dataset_id
        WHERE participant.run_id = ?
        GROUP BY rule.rule_id, rule.rule_name, rule.rule_type,
                 violation.rule_version_id, version.version, violation.severity
        ORDER BY violation_count DESC, rule.rule_name
        """,
        (run_id,),
    ).fetchall()
    return [dict(row) for row in rows]


def _dataset_run_summary(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "run_id": row["run_id"],
        "status": row["status"],
        "input_records": row["input_records"],
        "clean_records": row["clean_records"],
        "quarantined_records": row["quarantined_records"],
        "explicitly_accounted_records": row["explicitly_accounted_records"],
        "started_at": row["started_at"],
        "ended_at": row["ended_at"],
    }


def _require_run(connection: sqlite3.Connection, run_id: str) -> None:
    if connection.execute(
        "SELECT 1 FROM pipeline_runs WHERE run_id = ?", (run_id,)
    ).fetchone() is None:
        raise ReportNotFoundError(run_id)


def _require_dataset(connection: sqlite3.Connection, dataset_id: str) -> sqlite3.Row:
    row = connection.execute(
        "SELECT dataset_id, dataset_name FROM datasets WHERE dataset_id = ?",
        (dataset_id,),
    ).fetchone()
    if row is None:
        raise ReportNotFoundError(dataset_id)
    return row


def _run_status(connection: sqlite3.Connection, run_id: str) -> str:
    return connection.execute(
        "SELECT status FROM pipeline_runs WHERE run_id = ?", (run_id,)
    ).fetchone()["status"]


def _percentage(numerator: int | float, denominator: int | float) -> float:
    return round(numerator * 100.0 / denominator, 2) if denominator else 0.0
