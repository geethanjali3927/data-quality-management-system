"""Atomic, controlled publication of successful pipeline runs."""

import sqlite3
import uuid
from datetime import datetime, timezone

from app.database.connection import transaction


def publish_run(
    connection: sqlite3.Connection,
    *,
    run_id: str,
    published_at: str | None = None,
) -> tuple[str, ...]:
    """Publish every dataset in a successful run in one transaction.

    The function discovers participants from SQLite, verifies that all have
    succeeded and reconciled, then writes publication history and current
    pointers atomically. The connection must come from ``connect_database``.
    """
    if connection.in_transaction:
        raise sqlite3.ProgrammingError(
            "publication must own its transaction; nested transactions are not supported"
        )
    connection.create_function("dqm_publication_active", 0, lambda: 1)
    try:
        with transaction(connection, mode="IMMEDIATE"):
            return _publish_run_in_transaction(
                connection, run_id=run_id, published_at=published_at
            )
    finally:
        connection.create_function("dqm_publication_active", 0, lambda: 0)


def publish_run_in_transaction(
    connection: sqlite3.Connection,
    *,
    run_id: str,
    published_at: str | None = None,
) -> tuple[str, ...]:
    """Publish within a caller-owned transaction for atomic run finalization."""
    if not connection.in_transaction:
        raise sqlite3.ProgrammingError(
            "publication requires an active caller-owned transaction"
        )
    connection.create_function("dqm_publication_active", 0, lambda: 1)
    try:
        return _publish_run_in_transaction(
            connection, run_id=run_id, published_at=published_at
        )
    finally:
        connection.create_function("dqm_publication_active", 0, lambda: 0)


def _publish_run_in_transaction(
    connection: sqlite3.Connection,
    *,
    run_id: str,
    published_at: str | None,
) -> tuple[str, ...]:
    if not connection.in_transaction:
        raise sqlite3.ProgrammingError("publication requires a transaction")

    timestamp = published_at or datetime.now(timezone.utc).isoformat(
        timespec="microseconds"
    ).replace("+00:00", "Z")
    run = connection.execute(
        "SELECT status FROM pipeline_runs WHERE run_id = ?",
        (run_id,),
    ).fetchone()
    if run is None:
        raise LookupError(f"Pipeline run not found: {run_id}")
    if run["status"] != "succeeded":
        raise ValueError("Only successful pipeline runs can be published")

    participants = connection.execute(
        """
        SELECT run_dataset.run_dataset_id, run_dataset.dataset_id,
               run_dataset.status, run_dataset.reconciled,
               run_dataset.input_count, run_dataset.valid_count,
               run_dataset.rejected_count,
               reconciliation.run_dataset_id AS has_reconciliation,
               reconciliation.input_records,
               reconciliation.clean_records,
               reconciliation.quarantined_records,
               COALESCE(reconciliation.explicitly_accounted_records, 0)
                   AS explicitly_accounted_records
        FROM run_datasets AS run_dataset
        LEFT JOIN run_dataset_reconciliations AS reconciliation
          ON reconciliation.run_dataset_id = run_dataset.run_dataset_id
         AND reconciliation.dataset_id = run_dataset.dataset_id
        WHERE run_dataset.run_id = ?
        ORDER BY run_dataset.dataset_id
        """,
        (run_id,),
    ).fetchall()
    if not participants:
        raise ValueError("Cannot publish a run with no participating datasets")

    for participant in participants:
        has_consistent_reconciliation = (
            participant["has_reconciliation"] is None
            or (
                participant["input_records"] == participant["input_count"]
                and participant["clean_records"] == participant["valid_count"]
                and participant["quarantined_records"]
                == participant["rejected_count"]
            )
        )
        if (
            participant["status"] != "succeeded"
            or participant["reconciled"] != 1
            or participant["input_count"]
            != participant["valid_count"]
            + participant["rejected_count"]
            + participant["explicitly_accounted_records"]
            or not has_consistent_reconciliation
        ):
            raise ValueError("Every participating dataset must succeed and reconcile")

    participant_run_dataset_ids = {row["run_dataset_id"] for row in participants}
    existing_publications = connection.execute(
        """
        SELECT run_dataset_id
        FROM publication_history
        WHERE run_id = ?
        """,
        (run_id,),
    ).fetchall()
    if existing_publications:
        existing_ids = {row["run_dataset_id"] for row in existing_publications}
        if existing_ids == participant_run_dataset_ids:
            raise ValueError("This run has already been published")
        raise sqlite3.IntegrityError(
            "Run has incomplete publication history; refusing to publish"
        )

    publication_ids: list[str] = []
    for participant in participants:
        publication_id = str(uuid.uuid4())
        publication_ids.append(publication_id)
        connection.execute(
            """
            INSERT INTO publication_history
                (publication_id, run_id, dataset_id, run_dataset_id, published_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                publication_id,
                run_id,
                participant["dataset_id"],
                participant["run_dataset_id"],
                timestamp,
            ),
        )
        connection.execute(
            """
            INSERT INTO dataset_publications
                (dataset_id, run_dataset_id, published_at)
            VALUES (?, ?, ?)
            ON CONFLICT(dataset_id) DO UPDATE SET
                run_dataset_id = excluded.run_dataset_id,
                published_at = excluded.published_at
            """,
            (
                participant["dataset_id"],
                participant["run_dataset_id"],
                timestamp,
            ),
        )

    return tuple(publication_ids)
