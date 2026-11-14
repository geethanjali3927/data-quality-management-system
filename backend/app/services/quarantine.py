"""Read-only queries for quarantined records and their traceability data."""

import json
import sqlite3
from pathlib import Path
from typing import Any

from app.database.connection import connect_database


class QuarantineParentNotFoundError(LookupError):
    """Raised when a requested run or dataset does not exist."""


class QuarantinedRecordNotFoundError(LookupError):
    """Raised when a quarantined record is not part of the requested run."""


def list_run_quarantine(
    database_path: str | Path,
    run_id: str,
    *,
    limit: int = 100,
    offset: int = 0,
) -> list[dict[str, Any]]:
    """Return quarantined records from one run, retaining source and finding data."""
    connection = connect_database(database_path)
    try:
        _require_run(connection, run_id)
        rows = connection.execute(
            """
            SELECT record.run_record_id
            FROM run_records AS record
            JOIN run_datasets AS run_dataset
              ON run_dataset.run_dataset_id = record.run_dataset_id
            WHERE run_dataset.run_id = ? AND record.outcome = 'quarantined'
            ORDER BY run_dataset.dataset_id, record.source_file_id,
                     record.source_row_number, record.run_record_id
            LIMIT ? OFFSET ?
            """,
            (run_id, limit, offset),
        ).fetchall()
        return [
            _quarantine_record(connection, row["run_record_id"]) for row in rows
        ]
    finally:
        connection.close()


def get_run_quarantined_record(
    database_path: str | Path, run_id: str, record_id: str
) -> dict[str, Any]:
    """Return one quarantined record if it belongs to the requested run."""
    connection = connect_database(database_path)
    try:
        _require_run(connection, run_id)
        row = connection.execute(
            """
            SELECT record.run_record_id
            FROM run_records AS record
            JOIN run_datasets AS run_dataset
              ON run_dataset.run_dataset_id = record.run_dataset_id
            WHERE record.run_record_id = ?
              AND run_dataset.run_id = ?
              AND record.outcome = 'quarantined'
            """,
            (record_id, run_id),
        ).fetchone()
        if row is None:
            raise QuarantinedRecordNotFoundError(record_id)
        return _quarantine_record(connection, record_id)
    finally:
        connection.close()


def list_dataset_quarantine(
    database_path: str | Path,
    dataset_id: str,
    *,
    run_id: str | None = None,
    limit: int = 100,
    offset: int = 0,
) -> list[dict[str, Any]]:
    """Return quarantined records for a dataset, optionally limited to one run."""
    connection = connect_database(database_path)
    try:
        exists = connection.execute(
            "SELECT 1 FROM datasets WHERE dataset_id = ?", (dataset_id,)
        ).fetchone()
        if exists is None:
            raise QuarantineParentNotFoundError(dataset_id)
        if run_id is not None and connection.execute(
            "SELECT 1 FROM pipeline_runs WHERE run_id = ?", (run_id,)
        ).fetchone() is None:
            raise QuarantineParentNotFoundError(run_id)
        query = """
            SELECT record.run_record_id
            FROM run_records AS record
            JOIN run_datasets AS run_dataset
              ON run_dataset.run_dataset_id = record.run_dataset_id
            WHERE run_dataset.dataset_id = ? AND record.outcome = 'quarantined'
        """
        parameters: list[object] = [dataset_id]
        if run_id is not None:
            query += " AND run_dataset.run_id = ?"
            parameters.append(run_id)
        query += """
            ORDER BY run_dataset.started_at DESC, record.source_file_id,
                     record.source_row_number, record.run_record_id
            LIMIT ? OFFSET ?
        """
        parameters.extend((limit, offset))
        rows = connection.execute(query, parameters).fetchall()
        return [
            _quarantine_record(connection, row["run_record_id"]) for row in rows
        ]
    finally:
        connection.close()


def _require_run(connection: sqlite3.Connection, run_id: str) -> None:
    if connection.execute(
        "SELECT 1 FROM pipeline_runs WHERE run_id = ?", (run_id,)
    ).fetchone() is None:
        raise QuarantineParentNotFoundError(run_id)


def _quarantine_record(
    connection: sqlite3.Connection, record_id: str
) -> dict[str, Any]:
    row = connection.execute(
        """
        SELECT record.run_record_id, record.source_record_id,
               record.run_dataset_id, run_dataset.run_id,
               run_dataset.dataset_id, dataset.dataset_name,
               record.source_file_id, source_file.original_name,
               record.source_row_number, record.raw_payload_json,
               quarantine.transformed_payload_json, record.created_at
        FROM run_records AS record
        JOIN run_datasets AS run_dataset
          ON run_dataset.run_dataset_id = record.run_dataset_id
        JOIN datasets AS dataset
          ON dataset.dataset_id = run_dataset.dataset_id
        JOIN source_files AS source_file
          ON source_file.source_file_id = record.source_file_id
        LEFT JOIN quarantine_record_payloads AS quarantine
          ON quarantine.run_record_id = record.run_record_id
        WHERE record.run_record_id = ? AND record.outcome = 'quarantined'
        """,
        (record_id,),
    ).fetchone()
    if row is None:
        raise QuarantinedRecordNotFoundError(record_id)

    violations = connection.execute(
        """
        SELECT violation.violation_id, violation.rule_version_id,
               violation.violation_key, violation.severity,
               violation.blocks_record, violation.error_code,
               violation.field_name, violation.message, violation.created_at
        FROM record_violations AS violation
        WHERE violation.run_record_id = ?
        ORDER BY violation.created_at, violation.violation_id
        """,
        (record_id,),
    ).fetchall()
    processing_errors = connection.execute(
        """
        SELECT processing_error_id, field_name, error_code, message, created_at
        FROM record_processing_errors
        WHERE run_record_id = ?
        ORDER BY created_at, processing_error_id
        """,
        (record_id,),
    ).fetchall()
    return {
        "run_record_id": row["run_record_id"],
        "source_record_id": row["source_record_id"],
        "run_id": row["run_id"],
        "run_dataset_id": row["run_dataset_id"],
        "dataset_id": row["dataset_id"],
        "dataset_name": row["dataset_name"],
        "source_file_id": row["source_file_id"],
        "source_file_name": row["original_name"],
        "source_row_number": row["source_row_number"],
        "original_payload": json.loads(row["raw_payload_json"]),
        "transformed_payload": (
            json.loads(row["transformed_payload_json"])
            if row["transformed_payload_json"] is not None
            else None
        ),
        "violations": [dict(violation) for violation in violations],
        "processing_errors": [dict(error) for error in processing_errors],
        "created_at": row["created_at"],
    }
