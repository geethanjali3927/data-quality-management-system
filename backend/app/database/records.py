"""Controlled writes for staged-record finalization."""

import sqlite3
from typing import Literal

RecordOutcome = Literal["clean", "quarantined"]


def finalize_record(
    connection: sqlite3.Connection,
    *,
    run_record_id: str,
    outcome: RecordOutcome,
    transformed_payload_json: str | None = None,
) -> None:
    """Finalize one staged record inside an existing transaction.

    The caller must persist all record violations in the same transaction before
    calling this function. Database constraints and triggers reject an
    inconsistent outcome or a clean outcome with blocking violations.
    """
    if not connection.in_transaction:
        raise sqlite3.ProgrammingError(
            "record finalization must run inside a database transaction"
        )
    if outcome == "clean" and transformed_payload_json is None:
        raise ValueError("clean records require a transformed payload")
    if outcome == "quarantined" and transformed_payload_json is not None:
        raise ValueError("quarantined records cannot have a transformed payload")

    cursor = connection.execute(
        """
        UPDATE run_records
        SET outcome = ?,
            transformed_payload_json = ?,
            validation_complete = 1
        WHERE run_record_id = ? AND outcome = 'staged'
        """,
        (outcome, transformed_payload_json, run_record_id),
    )
    if cursor.rowcount != 1:
        raise LookupError(f"Staged record not found: {run_record_id}")
