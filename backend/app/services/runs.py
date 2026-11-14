"""Database-backed creation, status, cancellation, and recovery of pipeline runs."""

import hashlib
import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from app.database.connection import connect_database, transaction
from app.schemas.runs import RunCreate, RunResponse


class RunNotFoundError(LookupError):
    """Raised when a pipeline run does not exist."""


class RunDatasetNotFoundError(LookupError):
    """Raised when a requested participant dataset does not exist."""


class IdempotencyConflictError(Exception):
    """Raised when an idempotency key is reused for a different request."""


class RunStateConflictError(Exception):
    """Raised when a run cannot transition from its current terminal state."""


class RunConfigurationError(ValueError):
    """Raised when one of the requested datasets cannot be snapshotted."""


def submit_run(
    database_path: str | Path,
    request: RunCreate,
    *,
    idempotency_key: str | None,
) -> tuple[RunResponse, bool]:
    """Persist a run and all input snapshots before returning it to the worker."""
    normalized_key = idempotency_key.strip() if idempotency_key else None
    if normalized_key == "":
        raise ValueError("Idempotency-Key must not be empty.")
    canonical_request = _canonical_json(request.model_dump(mode="json"))
    request_hash = hashlib.sha256(canonical_request.encode("utf-8")).hexdigest()
    run_id = str(uuid.uuid4())
    created_at = _utc_timestamp()
    connection = connect_database(database_path)
    should_queue = True
    try:
        with transaction(connection):
            if normalized_key is not None:
                existing = connection.execute(
                    """
                    SELECT run_id, request_hash, status
                    FROM pipeline_runs WHERE idempotency_key = ?
                    """,
                    (normalized_key,),
                ).fetchone()
                if existing is not None:
                    if existing["request_hash"] != request_hash:
                        raise IdempotencyConflictError(normalized_key)
                    if existing["status"] == "failed":
                        connection.execute(
                            """
                            UPDATE pipeline_runs
                            SET status = 'queued', retry_count = retry_count + 1,
                                ended_at = NULL, error_code = NULL
                            WHERE run_id = ?
                            """,
                            (existing["run_id"],),
                        )
                        connection.execute(
                            """
                            UPDATE run_datasets
                            SET status = 'queued', progress_records = 0,
                                ended_at = NULL, error_code = NULL
                            WHERE run_id = ? AND status IN ('failed', 'blocked')
                            """,
                            (existing["run_id"],),
                        )
                        run_id = existing["run_id"]
                    else:
                        run_id = existing["run_id"]
                        should_queue = existing["status"] == "queued"
                    response = _get_run(connection, run_id)
                    return response, should_queue

            connection.execute(
                """
                INSERT INTO pipeline_runs
                    (run_id, status, idempotency_key, request_hash, created_at)
                VALUES (?, 'queued', ?, ?, ?)
                """,
                (run_id, normalized_key, request_hash if normalized_key else None, created_at),
            )
            participants = {
                dataset.dataset_id: dataset for dataset in request.datasets
            }
            run_dataset_ids: dict[str, str] = {}
            for dataset_id, dataset_request in participants.items():
                exists = connection.execute(
                    "SELECT 1 FROM datasets WHERE dataset_id = ?", (dataset_id,)
                ).fetchone()
                if exists is None:
                    raise RunDatasetNotFoundError(dataset_id)
                active_schema = connection.execute(
                    """
                    SELECT schema_version_id
                    FROM dataset_active_schema_versions
                    WHERE dataset_id = ?
                    """,
                    (dataset_id,),
                ).fetchone()
                if active_schema is None:
                    raise RunConfigurationError(
                        f"Dataset {dataset_id} does not have an active schema."
                    )
                run_dataset_id = str(uuid.uuid4())
                run_dataset_ids[dataset_id] = run_dataset_id
                connection.execute(
                    """
                    INSERT INTO run_datasets
                        (run_dataset_id, run_id, dataset_id, schema_version_id, status)
                    VALUES (?, ?, ?, ?, 'queued')
                    """,
                    (
                        run_dataset_id,
                        run_id,
                        dataset_id,
                        active_schema["schema_version_id"],
                    ),
                )

            for dataset_id, run_dataset_id in run_dataset_ids.items():
                active_rules = connection.execute(
                    """
                    SELECT rule.rule_type, version.rule_version_id,
                           version.reference_dataset_id
                    FROM validation_rules AS rule
                    JOIN validation_rule_active_versions AS active
                      ON active.rule_id = rule.rule_id
                    JOIN rule_versions AS version
                      ON version.rule_version_id = active.rule_version_id
                    WHERE rule.dataset_id = ? AND version.enabled = 1
                    ORDER BY rule.rule_id
                    """,
                    (dataset_id,),
                ).fetchall()
                for rule in active_rules:
                    connection.execute(
                        """
                        INSERT INTO run_rule_selections
                            (run_rule_selection_id, run_dataset_id, run_id,
                             dataset_id, rule_version_id, selected_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            str(uuid.uuid4()),
                            run_dataset_id,
                            run_id,
                            dataset_id,
                            rule["rule_version_id"],
                            created_at,
                        ),
                    )
                    reference_id = rule["reference_dataset_id"]
                    reference_run_dataset_id = None
                    reference_run_id = None
                    reference_mode = None
                    if rule["rule_type"] == "referential_integrity":
                        if reference_id is None:
                            raise RunConfigurationError(
                                "A referential-integrity version has no reference dataset."
                            )
                        if reference_id in run_dataset_ids:
                            reference_run_dataset_id = run_dataset_ids[reference_id]
                            reference_run_id = run_id
                            reference_mode = "same_run"
                        else:
                            published_reference = connection.execute(
                                """
                                SELECT publication.run_dataset_id, run_dataset.run_id
                                FROM dataset_publications AS publication
                                JOIN run_datasets AS run_dataset
                                  ON run_dataset.run_dataset_id =
                                      publication.run_dataset_id
                                 AND run_dataset.dataset_id = publication.dataset_id
                                WHERE publication.dataset_id = ?
                                """,
                                (reference_id,),
                            ).fetchone()
                            if published_reference is None:
                                raise RunConfigurationError(
                                    "A referenced dataset must participate in this run "
                                    "or have a published snapshot."
                                )
                            reference_run_dataset_id = published_reference[
                                "run_dataset_id"
                            ]
                            reference_run_id = published_reference["run_id"]
                            reference_mode = "published_snapshot"
                    connection.execute(
                        """
                        INSERT INTO run_rule_results
                            (run_rule_result_id, run_dataset_id, run_id, dataset_id,
                             rule_version_id, reference_dataset_id,
                             reference_run_dataset_id, reference_run_id,
                             reference_mode)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            str(uuid.uuid4()),
                            run_dataset_id,
                            run_id,
                            dataset_id,
                            rule["rule_version_id"],
                            reference_id,
                            reference_run_dataset_id,
                            reference_run_id,
                            reference_mode,
                        ),
                    )

            for dataset_request in request.datasets:
                run_dataset_id = run_dataset_ids[dataset_request.dataset_id]
                _insert_source_inputs(
                    connection,
                    run_id=run_id,
                    run_dataset_id=run_dataset_id,
                    dataset_id=dataset_request.dataset_id,
                    files=dataset_request.source_files,
                    created_at=created_at,
                )

        return get_run(database_path, run_id), True
    finally:
        connection.close()


def list_runs(
    database_path: str | Path, *, limit: int = 100, offset: int = 0
) -> list[RunResponse]:
    connection = connect_database(database_path)
    try:
        run_ids = connection.execute(
            """
            SELECT run_id FROM pipeline_runs
            ORDER BY created_at DESC, run_id DESC LIMIT ? OFFSET ?
            """,
            (limit, offset),
        ).fetchall()
        return [_get_run(connection, row["run_id"]) for row in run_ids]
    finally:
        connection.close()


def get_run(database_path: str | Path, run_id: str) -> RunResponse:
    connection = connect_database(database_path)
    try:
        return _get_run(connection, run_id)
    finally:
        connection.close()


def cancel_run(database_path: str | Path, run_id: str) -> RunResponse:
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            run = connection.execute(
                "SELECT status FROM pipeline_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if run is None:
                raise RunNotFoundError(run_id)
            if run["status"] == "cancelled":
                return _get_run(connection, run_id)
            if run["status"] not in {"queued", "running"}:
                raise RunStateConflictError(run_id)
            connection.execute(
                """
                UPDATE pipeline_runs
                SET status = 'cancelled', ended_at = ?, error_code = NULL
                WHERE run_id = ?
                """,
                (_utc_timestamp(), run_id),
            )
            return _get_run(connection, run_id)
    finally:
        connection.close()


def recover_interrupted_runs(database_path: str | Path) -> list[str]:
    """Requeue active runs from a prior process after rolling back partial work."""
    connection = connect_database(database_path)
    recovered: list[str] = []
    now = _utc_timestamp()
    try:
        with transaction(connection):
            rows = connection.execute(
                "SELECT run_id FROM pipeline_runs WHERE status = 'running'"
            ).fetchall()
            for row in rows:
                run_id = row["run_id"]
                connection.execute(
                    """
                    UPDATE run_attempts
                    SET status = 'interrupted', ended_at = ?,
                        lease_expires_at = NULL, error_code = 'WORKER_INTERRUPTED'
                    WHERE run_id = ? AND status = 'running'
                    """,
                    (now, run_id),
                )
                connection.execute(
                    """
                    UPDATE run_datasets
                    SET status = 'queued', progress_records = 0,
                        ended_at = NULL, error_code = NULL
                    WHERE run_id = ? AND status = 'running'
                    """,
                    (run_id,),
                )
                connection.execute(
                    """
                    UPDATE pipeline_runs
                    SET status = 'queued', retry_count = retry_count + 1,
                        ended_at = NULL, error_code = NULL
                    WHERE run_id = ?
                    """,
                    (run_id,),
                )
                recovered.append(run_id)
            queued = connection.execute(
                "SELECT run_id FROM pipeline_runs WHERE status = 'queued'"
            ).fetchall()
            recovered.extend(row["run_id"] for row in queued if row["run_id"] not in recovered)
        return recovered
    finally:
        connection.close()


def start_attempt(
    database_path: str | Path,
    run_id: str,
    *,
    worker_id: str,
    lease_seconds: int = 300,
) -> str | None:
    """Claim a queued run and create its durable execution attempt."""
    connection = connect_database(database_path)
    timestamp = _utc_timestamp()
    lease_expires = (
        datetime.now(timezone.utc) + timedelta(seconds=lease_seconds)
    ).isoformat(timespec="microseconds").replace("+00:00", "Z")
    attempt_id = str(uuid.uuid4())
    try:
        with transaction(connection):
            run = connection.execute(
                "SELECT status FROM pipeline_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if run is None or run["status"] != "queued":
                return None
            connection.execute(
                """
                UPDATE pipeline_runs
                SET status = 'running', started_at = COALESCE(started_at, ?),
                    ended_at = NULL, error_code = NULL
                WHERE run_id = ?
                """,
                (timestamp, run_id),
            )
            datasets = connection.execute(
                "SELECT run_dataset_id FROM run_datasets WHERE run_id = ?",
                (run_id,),
            ).fetchall()
            if not datasets:
                raise RunConfigurationError("A pipeline run must include a dataset.")
            for dataset in datasets:
                connection.execute(
                    """
                    UPDATE run_datasets
                    SET status = 'running',
                        started_at = COALESCE(started_at, ?),
                        progress_records = 0,
                        ended_at = NULL,
                        error_code = NULL
                    WHERE run_dataset_id = ? AND status = 'queued'
                    """,
                    (timestamp, dataset["run_dataset_id"]),
                )
            attempt_number = connection.execute(
                "SELECT COALESCE(MAX(attempt_number), 0) + 1 FROM run_attempts "
                "WHERE run_id = ?",
                (run_id,),
            ).fetchone()[0]
            connection.execute(
                """
                INSERT INTO run_attempts
                    (attempt_id, run_id, attempt_number, status, worker_id,
                     lease_expires_at, started_at)
                VALUES (?, ?, ?, 'running', ?, ?, ?)
                """,
                (
                    attempt_id,
                    run_id,
                    attempt_number,
                    worker_id,
                    lease_expires,
                    timestamp,
                ),
            )
        return attempt_id
    finally:
        connection.close()


def mark_run_failed(
    database_path: str | Path,
    run_id: str,
    attempt_id: str,
    *,
    error_code: str = "PIPELINE_EXECUTION_FAILED",
) -> None:
    """Persist a terminal failure after the processing transaction rolls back."""
    connection = connect_database(database_path)
    timestamp = _utc_timestamp()
    try:
        with transaction(connection):
            run = connection.execute(
                "SELECT status FROM pipeline_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if run is None or run["status"] != "running":
                return
            connection.execute(
                """
                UPDATE run_attempts
                SET status = 'failed', ended_at = ?, lease_expires_at = NULL,
                    error_code = ?
                WHERE attempt_id = ? AND status = 'running'
                """,
                (timestamp, error_code, attempt_id),
            )
            connection.execute(
                """
                UPDATE run_datasets
                SET status = 'failed', ended_at = ?, error_code = ?
                WHERE run_id = ? AND status = 'running'
                """,
                (timestamp, error_code, run_id),
            )
            connection.execute(
                """
                UPDATE pipeline_runs
                SET status = 'failed', ended_at = ?, error_code = ?
                WHERE run_id = ?
                """,
                (timestamp, error_code, run_id),
            )
    finally:
        connection.close()


def _insert_source_inputs(
    connection: sqlite3.Connection,
    *,
    run_id: str,
    run_dataset_id: str,
    dataset_id: str,
    files: list[Any],
    created_at: str,
) -> None:
    for source_file in files:
        file_id = str(uuid.uuid4())
        records_json = _canonical_json(
            [record.model_dump(mode="json") for record in source_file.records]
        )
        source_hash = hashlib.sha256(records_json.encode("utf-8")).hexdigest()
        connection.execute(
            """
            INSERT INTO source_files
                (source_file_id, run_dataset_id, dataset_id, original_name,
                 sha256, byte_size, storage_key, metadata_json, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                file_id,
                run_dataset_id,
                dataset_id,
                source_file.name,
                source_hash,
                len(records_json.encode("utf-8")),
                f"inline:{run_id}:{file_id}",
                _canonical_json({"record_count": len(source_file.records)}),
                created_at,
            ),
        )
        for index, record in enumerate(source_file.records, start=1):
            source_record_id = record.source_record_id or f"row-{record.row_number or index}"
            row_number = record.row_number or index
            connection.execute(
                """
                INSERT INTO run_records
                    (run_record_id, source_file_id, source_record_id,
                     run_dataset_id, dataset_id, source_row_number,
                     raw_payload_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    str(uuid.uuid4()),
                    file_id,
                    source_record_id,
                    run_dataset_id,
                    dataset_id,
                    row_number,
                    _canonical_json(record.payload),
                    created_at,
                ),
            )


def _get_run(connection: sqlite3.Connection, run_id: str) -> RunResponse:
    row = connection.execute(
        """
        SELECT run_id, status, idempotency_key, created_at, started_at,
               ended_at, error_code, retry_count
        FROM pipeline_runs WHERE run_id = ?
        """,
        (run_id,),
    ).fetchone()
    if row is None:
        raise RunNotFoundError(run_id)
    dataset_rows = connection.execute(
        """
        SELECT run_dataset.run_dataset_id, run_dataset.dataset_id,
               run_dataset.schema_version_id, run_dataset.status,
               run_dataset.progress_records, run_dataset.input_count,
               run_dataset.valid_count, run_dataset.rejected_count,
               run_dataset.reconciled,
               COALESCE(
                   reconciliation.input_records,
                   source_counts.record_count,
                   0
               )
                   AS input_records,
               COALESCE(reconciliation.clean_records, run_dataset.valid_count)
                   AS clean_records,
               COALESCE(
                   reconciliation.quarantined_records, run_dataset.rejected_count
               ) AS quarantined_records,
               COALESCE(reconciliation.explicitly_accounted_records, 0)
                   AS explicitly_accounted_records,
               COALESCE(reconciliation.exclusions_json, '[]') AS exclusions_json
        FROM run_datasets AS run_dataset
        LEFT JOIN run_dataset_reconciliations AS reconciliation
          ON reconciliation.run_dataset_id = run_dataset.run_dataset_id
         AND reconciliation.dataset_id = run_dataset.dataset_id
        LEFT JOIN (
            SELECT run_dataset_id, COUNT(*) AS record_count
            FROM run_records GROUP BY run_dataset_id
        ) AS source_counts
          ON source_counts.run_dataset_id = run_dataset.run_dataset_id
        WHERE run_dataset.run_id = ?
        ORDER BY run_dataset.dataset_id
        """,
        (run_id,),
    ).fetchall()
    total_records = sum(item["input_records"] for item in dataset_rows)
    processed_records = sum(item["progress_records"] for item in dataset_rows)
    if row["status"] == "succeeded":
        progress = 100.0
    elif total_records == 0:
        progress = 0.0
    else:
        progress = min(100.0, processed_records * 100.0 / total_records)
    return RunResponse(
        run_id=row["run_id"],
        status=row["status"],
        idempotency_key=row["idempotency_key"],
        created_at=row["created_at"],
        started_at=row["started_at"],
        ended_at=row["ended_at"],
        error_code=row["error_code"],
        retry_count=row["retry_count"],
        processed_records=processed_records,
        total_records=total_records,
        progress_percent=progress,
        datasets=[
            {
                "run_dataset_id": dataset["run_dataset_id"],
                "dataset_id": dataset["dataset_id"],
                "schema_version_id": dataset["schema_version_id"],
                "status": dataset["status"],
                "progress_records": dataset["progress_records"],
                "input_records": dataset["input_records"],
                "clean_records": dataset["clean_records"],
                "quarantined_records": dataset["quarantined_records"],
                "explicitly_accounted_records": dataset[
                    "explicitly_accounted_records"
                ],
                "exclusions": json.loads(dataset["exclusions_json"]),
                "reconciled": bool(dataset["reconciled"]),
            }
            for dataset in dataset_rows
        ],
    )


def _canonical_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )
