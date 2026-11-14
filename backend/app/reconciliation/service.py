"""Persistence for run-dataset input/output accounting."""

import json
import sqlite3
from datetime import datetime, timezone
from typing import Any


class ReconciliationError(ValueError):
    """Raised when persisted record outcomes do not fully account for inputs."""


def reconcile_run_dataset(
    connection: sqlite3.Connection,
    *,
    run_dataset_id: str,
    exclusions: list[dict[str, Any]] | None = None,
) -> dict[str, int]:
    """Persist reconciliation after every staged input has a final outcome.

    Exclusions are explicit accounting entries for records intentionally removed
    before clean/quarantine classification. They must be described individually.
    """
    if not connection.in_transaction:
        raise sqlite3.ProgrammingError(
            "reconciliation must run inside a database transaction"
        )

    run_dataset = connection.execute(
        """
        SELECT dataset_id, status FROM run_datasets
        WHERE run_dataset_id = ?
        """,
        (run_dataset_id,),
    ).fetchone()
    if run_dataset is None:
        raise LookupError(f"Run dataset not found: {run_dataset_id}")

    counts = connection.execute(
        """
        SELECT COUNT(*) AS input_records,
               SUM(CASE WHEN outcome = 'clean' THEN 1 ELSE 0 END) AS clean_records,
               SUM(CASE WHEN outcome = 'quarantined' THEN 1 ELSE 0 END)
                   AS quarantined_records,
               SUM(CASE WHEN outcome = 'staged' THEN 1 ELSE 0 END) AS staged_records
        FROM run_records
        WHERE run_dataset_id = ?
        """,
        (run_dataset_id,),
    ).fetchone()

    if counts["staged_records"]:
        raise ReconciliationError("Every input record must be finalized before reconciliation.")

    accounted = exclusions or []
    if any(
        not isinstance(item, dict)
        or type(item.get("source_record_id")) is not str
        or not item["source_record_id"]
        or type(item.get("reason")) is not str
        or not item["reason"]
        for item in accounted
    ):
        raise ReconciliationError(
            "Each explicitly accounted record requires source_record_id and reason."
        )
    source_record_ids = [item["source_record_id"] for item in accounted]
    if len(set(source_record_ids)) != len(source_record_ids):
        raise ReconciliationError("Explicitly accounted source records must be unique.")

    clean_records = int(counts["clean_records"] or 0)
    quarantined_records = int(counts["quarantined_records"] or 0)
    explicitly_accounted = len(accounted)
    input_records = int(counts["input_records"]) + explicitly_accounted
    if input_records != clean_records + quarantined_records + explicitly_accounted:
        raise ReconciliationError(
            "Input records do not equal clean, quarantined, and explicitly accounted records."
        )

    timestamp = _utc_timestamp()
    exclusions_json = json.dumps(
        accounted, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    connection.execute(
        """
        INSERT INTO run_dataset_reconciliations (
            run_dataset_id, dataset_id, input_records, clean_records,
            quarantined_records, explicitly_accounted_records,
            exclusions_json, reconciled_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            run_dataset_id,
            run_dataset["dataset_id"],
            input_records,
            clean_records,
            quarantined_records,
            explicitly_accounted,
            exclusions_json,
            timestamp,
        ),
    )
    connection.execute(
        """
        UPDATE run_datasets
        SET input_count = ?, valid_count = ?, rejected_count = ?,
            reconciled = 1, progress_records = ?
        WHERE run_dataset_id = ?
        """,
        (
            input_records,
            clean_records,
            quarantined_records,
            input_records,
            run_dataset_id,
        ),
    )
    return {
        "input_records": input_records,
        "clean_records": clean_records,
        "quarantined_records": quarantined_records,
        "explicitly_accounted_records": explicitly_accounted,
    }


def _utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )
