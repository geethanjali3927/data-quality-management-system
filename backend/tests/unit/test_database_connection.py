"""Unit tests for SQLite connection and transaction behavior."""

import sqlite3
from pathlib import Path

import pytest

from app.database.connection import connect_database, transaction
from app.database.initialize import initialize_database


def test_foreign_keys_are_enabled_on_every_connection(database_path: Path) -> None:
    initialize_database(database_path)

    first = connect_database(database_path)
    second = connect_database(database_path)
    try:
        assert first.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert second.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    finally:
        first.close()
        second.close()


def test_transaction_rolls_back_on_error(database_path: Path) -> None:
    connection = connect_database(database_path)
    try:
        connection.execute(
            "CREATE TABLE rollback_probe (value TEXT PRIMARY KEY)"
        )
        with pytest.raises(RuntimeError, match="force rollback"):
            with transaction(connection):
                connection.execute(
                    "INSERT INTO rollback_probe (value) VALUES (?)",
                    ("uncommitted",),
                )
                raise RuntimeError("force rollback")

        assert connection.execute(
            "SELECT value FROM rollback_probe"
        ).fetchall() == []
        assert connection.in_transaction is False
    finally:
        connection.close()


def test_invalid_transaction_mode_is_rejected(database_path: Path) -> None:
    connection = connect_database(database_path)
    try:
        with pytest.raises(ValueError, match="Unsupported transaction mode"):
            with transaction(connection, mode="IMMEDIATE; DROP TABLE datasets"):
                pass
        assert connection.in_transaction is False
    finally:
        connection.close()


def test_foreign_key_is_enforced(database_path: Path) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                """
                INSERT INTO dataset_schema_versions
                    (schema_version_id, dataset_id, version, schema_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                ("schema-orphan", "missing-dataset", 1, "{}", "2026-01-01T00:00:00Z"),
            )
    finally:
        connection.close()


def test_foreign_key_mismatch_is_rejected(database_path: Path) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        with connection:
            connection.execute(
                "INSERT INTO datasets (dataset_id, dataset_name, created_at) "
                "VALUES (?, ?, ?)",
                ("dataset-a", "Dataset A", "2026-01-01T00:00:00Z"),
            )
            connection.execute(
                "INSERT INTO datasets (dataset_id, dataset_name, created_at) "
                "VALUES (?, ?, ?)",
                ("dataset-b", "Dataset B", "2026-01-01T00:00:00Z"),
            )
            connection.execute(
                """
                INSERT INTO dataset_schema_versions
                    (schema_version_id, dataset_id, version, schema_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                ("schema-a", "dataset-a", 1, "{}", "2026-01-01T00:00:00Z"),
            )
            connection.execute(
                """
                INSERT INTO dataset_schema_versions
                    (schema_version_id, dataset_id, version, schema_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                ("schema-b", "dataset-b", 1, "{}", "2026-01-01T00:00:00Z"),
            )
            connection.execute(
                "INSERT INTO validation_rules "
                "(rule_id, dataset_id, rule_name, rule_type) VALUES (?, ?, ?, ?)",
                ("rule-b", "dataset-b", "required", "completeness"),
            )
            connection.execute(
                """
                INSERT INTO rule_versions
                    (rule_version_id, rule_id, dataset_id, version,
                     configuration_json, severity, enabled, reference_dataset_id,
                     created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "rule-version-b",
                    "rule-b",
                    "dataset-b",
                    1,
                    "{}",
                    "error",
                    1,
                    None,
                    "2026-01-01T00:00:00Z",
                ),
            )
            connection.execute(
                """
                INSERT INTO pipeline_runs
                    (run_id, status, created_at)
                VALUES (?, ?, ?)
                """,
                ("run-a", "queued", "2026-01-01T00:00:00Z"),
            )
            with pytest.raises(sqlite3.IntegrityError):
                connection.execute(
                    """
                    INSERT INTO run_datasets
                        (run_dataset_id, run_id, dataset_id, schema_version_id, status)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    ("run-dataset-a", "run-a", "dataset-a", "schema-b", "queued"),
                )
    finally:
        connection.close()
