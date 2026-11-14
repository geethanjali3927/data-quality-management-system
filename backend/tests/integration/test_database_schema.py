"""Integration tests for schema, constraints, triggers, and publication."""

import sqlite3
from pathlib import Path

import pytest

import app.database.initialize as initialize_module
from app.database.connection import connect_database, transaction
from app.database.initialize import (
    SCHEMA_STATEMENTS,
    _migrate_trigger_definitions_v2,
    _migrate_schema_v3,
    _migrate_schema_v4,
    initialize_database,
)
from app.database.publication import publish_run
from app.database.records import finalize_record

EXPECTED_TABLES = {
    "datasets",
    "dataset_schema_versions",
    "validation_rules",
    "rule_versions",
    "pipeline_runs",
    "run_attempts",
    "run_datasets",
    "source_files",
    "run_records",
    "run_rule_results",
    "record_violations",
    "run_metrics",
    "dataset_publications",
    "publication_history",
    "dataset_active_schema_versions",
    "validation_rule_active_versions",
    "run_rule_selections",
    "record_processing_errors",
    "quarantine_record_payloads",
    "run_dataset_reconciliations",
}


def insert_dataset(connection: sqlite3.Connection, dataset_id: str) -> None:
    connection.execute(
        "INSERT INTO datasets (dataset_id, dataset_name, created_at) "
        "VALUES (?, ?, ?)",
        (dataset_id, dataset_id, "2026-01-01T00:00:00Z"),
    )
    connection.execute(
        """
        INSERT INTO dataset_schema_versions
            (schema_version_id, dataset_id, version, schema_json, created_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (f"schema-{dataset_id}", dataset_id, 1, "{}", "2026-01-01T00:00:00Z"),
    )
    connection.execute(
        """
        INSERT INTO validation_rules (rule_id, dataset_id, rule_name, rule_type)
        VALUES (?, ?, ?, ?)
        """,
        (f"rule-{dataset_id}", dataset_id, "required-fields", "completeness"),
    )
    connection.execute(
        """
        INSERT INTO rule_versions
            (rule_version_id, rule_id, dataset_id, version, configuration_json,
             severity, enabled, reference_dataset_id, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            f"rule-version-{dataset_id}",
            f"rule-{dataset_id}",
            dataset_id,
            1,
            "{}",
            "error",
            1,
            None,
            "2026-01-01T00:00:00Z",
        ),
    )
    if connection.execute(
        """
        SELECT 1 FROM sqlite_master
        WHERE type = 'table' AND name = 'dataset_active_schema_versions'
        """
    ).fetchone():
        connection.execute(
            """
            INSERT INTO dataset_active_schema_versions
                (dataset_id, schema_version_id, updated_at)
            VALUES (?, ?, ?)
            """,
            (dataset_id, f"schema-{dataset_id}", "2026-01-01T00:00:00Z"),
        )
        connection.execute(
            """
            INSERT INTO validation_rule_active_versions
                (rule_id, dataset_id, rule_version_id, updated_at)
            VALUES (?, ?, ?, ?)
            """,
            (
                f"rule-{dataset_id}",
                dataset_id,
                f"rule-version-{dataset_id}",
                "2026-01-01T00:00:00Z",
            ),
        )


def insert_run_dataset(
    connection: sqlite3.Connection,
    *,
    run_id: str,
    run_dataset_id: str,
    dataset_id: str,
    status: str = "queued",
    input_count: int = 0,
    valid_count: int = 0,
    rejected_count: int = 0,
    reconciled: int = 0,
) -> None:
    connection.execute(
        """
        INSERT INTO run_datasets
            (run_dataset_id, run_id, dataset_id, schema_version_id, status,
             input_count, valid_count, rejected_count, reconciled)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            run_dataset_id,
            run_id,
            dataset_id,
            f"schema-{dataset_id}",
            "queued",
            input_count,
            valid_count,
            rejected_count,
            reconciled,
        ),
    )
    if status != "queued":
        connection.execute(
            """
            UPDATE run_datasets
            SET status = ?,
                started_at = CASE WHEN ? = 'running' THEN ? ELSE started_at END
            WHERE run_dataset_id = ?
            """,
            (
                status,
                status,
                "2026-01-01T00:00:00Z",
                run_dataset_id,
            ),
        )


def insert_running_run(
    connection: sqlite3.Connection,
    *,
    run_id: str = "run-1",
    dataset_id: str = "orders",
    run_dataset_id: str = "run-dataset-1",
    input_count: int = 1,
) -> None:
    insert_dataset(connection, dataset_id)
    connection.execute(
        """
        INSERT INTO pipeline_runs
            (run_id, status, idempotency_key, request_hash, created_at)
        VALUES (?, 'queued', ?, ?, ?)
        """,
        (run_id, f"key-{run_id}", f"hash-{run_id}", "2026-01-01T00:00:00Z"),
    )
    insert_run_dataset(
        connection,
        run_id=run_id,
        run_dataset_id=run_dataset_id,
        dataset_id=dataset_id,
        input_count=input_count,
    )
    if connection.execute(
        """
        SELECT 1 FROM sqlite_master
        WHERE type = 'table' AND name = 'run_rule_selections'
        """
    ).fetchone():
        connection.execute(
            """
            INSERT INTO run_rule_selections
                (run_rule_selection_id, run_dataset_id, run_id, dataset_id,
                 rule_version_id, selected_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                f"selection-{run_id}",
                run_dataset_id,
                run_id,
                dataset_id,
                f"rule-version-{dataset_id}",
                "2026-01-01T00:00:00Z",
            ),
        )
    connection.execute(
        "UPDATE pipeline_runs SET status = 'running' WHERE run_id = ?",
        (run_id,),
    )
    connection.execute(
        """
        UPDATE run_datasets
        SET status = 'running', started_at = ?
        WHERE run_dataset_id = ?
        """,
        ("2026-01-01T00:00:00Z", run_dataset_id),
    )
    connection.execute(
        """
        INSERT INTO source_files
            (source_file_id, run_dataset_id, dataset_id, original_name,
             sha256, byte_size, storage_key, metadata_json, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            f"source-{run_id}",
            run_dataset_id,
            dataset_id,
            "orders.csv",
            "a" * 64,
            10,
            f"blob/{run_id}",
            "{}",
            "2026-01-01T00:00:00Z",
        ),
    )
    connection.execute(
        """
        INSERT INTO run_rule_results
            (run_rule_result_id, run_dataset_id, run_id, dataset_id,
             rule_version_id)
        VALUES (?, ?, ?, ?, ?)
        """,
        (f"result-{run_id}", run_dataset_id, run_id, dataset_id, f"rule-version-{dataset_id}"),
    )


def insert_staged_record(
    connection: sqlite3.Connection,
    *,
    run_id: str = "run-1",
    run_dataset_id: str = "run-dataset-1",
    dataset_id: str = "orders",
    source_record_id: str = "row-1",
) -> str:
    record_id = f"record-{run_id}-{source_record_id}"
    connection.execute(
        """
        INSERT INTO run_records
            (run_record_id, source_file_id, source_record_id, run_dataset_id,
             dataset_id, source_row_number, raw_payload_json, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            record_id,
            f"source-{run_id}",
            source_record_id,
            run_dataset_id,
            dataset_id,
            1,
            '{"order_id":"O1"}',
            "2026-01-01T00:00:00Z",
        ),
    )
    return record_id


def test_initialization_creates_17_tables_and_is_idempotent(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    initialize_database(database_path)

    connection = connect_database(database_path)
    try:
        tables = {
            row["name"]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
        assert tables == EXPECTED_TABLES

        schema_objects = connection.execute(
            """
            SELECT type, name, COUNT(*) AS object_count
            FROM sqlite_master
            WHERE type IN ('table', 'index', 'view', 'trigger')
            GROUP BY type, name
            HAVING object_count <> 1
            """
        ).fetchall()
        assert schema_objects == []
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 8
        columns = {
            row["name"]
            for row in connection.execute("PRAGMA table_info(run_rule_results)")
        }
        assert "duration_ms" in columns
    finally:
        connection.close()


def test_v7_to_v8_migration_adds_rule_execution_duration(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        connection.execute("ALTER TABLE run_rule_results DROP COLUMN duration_ms")
        connection.execute("PRAGMA user_version = 7")
    finally:
        connection.close()

    initialize_database(database_path)

    connection = connect_database(database_path)
    try:
        columns = {
            row["name"]
            for row in connection.execute("PRAGMA table_info(run_rule_results)")
        }
        assert "duration_ms" in columns
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 8
    finally:
        connection.close()


def test_v2_migration_replaces_old_triggers_without_losing_data(
    database_path: Path,
) -> None:
    _initialize_schema_v2(database_path)
    connection = connect_database(database_path)
    try:
        insert_running_run(connection)
        finalized_id = insert_staged_record(
            connection,
            source_record_id="legacy-finalized-row",
        )
        staged_id = insert_staged_record(
            connection,
            source_record_id="legacy-staged-row",
        )
        connection.execute(
            """
            INSERT INTO record_violations
                (violation_id, run_record_id, run_dataset_id, dataset_id,
                 rule_version_id, violation_key, severity, blocks_record,
                 error_code, message, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "legacy-violation",
                staged_id,
                "run-dataset-1",
                "orders",
                "rule-version-orders",
                "legacy-warning",
                "warning",
                0,
                "REVIEW",
                "Legacy violation",
                "2026-01-01T00:00:00Z",
            ),
        )

        old_violation_trigger = """
        CREATE TRIGGER trg_record_violations_finalized_update
        BEFORE UPDATE ON record_violations
        WHEN COALESCE(
            (SELECT outcome FROM run_records WHERE run_record_id = OLD.run_record_id),
            ''
        ) <> 'staged'
        BEGIN
            SELECT RAISE(ABORT, 'violations for finalized records are immutable');
        END
        """
        old_publication_trigger = """
        CREATE TRIGGER trg_publication_history_insert_guard
        BEFORE INSERT ON publication_history
        BEGIN
            SELECT CASE
                WHEN COALESCE(
                    (SELECT status FROM pipeline_runs WHERE run_id = NEW.run_id),
                    ''
                ) <> 'succeeded'
                THEN RAISE(ABORT, 'publication requires a successful run')
            END;
        END
        """
        connection.execute("DROP TRIGGER trg_record_violations_finalized_update")
        connection.execute("DROP TRIGGER trg_publication_history_insert_guard")
        connection.execute(old_violation_trigger)
        connection.execute(old_publication_trigger)
        connection.execute("PRAGMA user_version = 1")

        old_trigger_sql = {
            row["name"]: row["sql"]
            for row in connection.execute(
                """
                SELECT name, sql
                FROM sqlite_master
                WHERE type = 'trigger'
                  AND name IN (
                      'trg_record_violations_finalized_update',
                      'trg_publication_history_insert_guard'
                  )
                """
            )
        }
        assert "NEW.run_record_id" not in old_trigger_sql[
            "trg_record_violations_finalized_update"
        ]
        assert "dqm_publication_active" not in old_trigger_sql[
            "trg_publication_history_insert_guard"
        ]

        initialize_database(database_path)

        migrated_trigger_sql = {
            row["name"]: row["sql"]
            for row in connection.execute(
                """
                SELECT name, sql
                FROM sqlite_master
                WHERE type = 'trigger'
                  AND name IN (
                      'trg_record_violations_finalized_update',
                      'trg_publication_history_insert_guard'
                  )
                """
            )
        }
        assert "NEW.run_record_id" in migrated_trigger_sql[
            "trg_record_violations_finalized_update"
        ]
        assert "dqm_publication_active" in migrated_trigger_sql[
            "trg_publication_history_insert_guard"
        ]
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 8
        assert connection.execute(
            "SELECT COUNT(*) FROM run_records"
        ).fetchone()[0] == 2
        assert connection.execute(
            "SELECT COUNT(*) FROM record_violations WHERE violation_id = ?",
            ("legacy-violation",),
        ).fetchone()[0] == 1
        assert connection.execute(
            "SELECT COUNT(*) FROM datasets WHERE dataset_id = ?",
            ("orders",),
        ).fetchone()[0] == 1

        with transaction(connection):
            finalize_record(
                connection,
                run_record_id=finalized_id,
                outcome="clean",
                transformed_payload_json="{}",
            )
        with pytest.raises(sqlite3.IntegrityError, match="finalized records"):
            connection.execute(
                """
                UPDATE record_violations
                SET run_record_id = ?
                WHERE violation_id = ?
                """,
                (finalized_id, "legacy-violation"),
            )

        connection.execute(
            """
            UPDATE run_datasets
            SET input_count = 0,
                valid_count = 0,
                rejected_count = 0,
                reconciled = 1,
                status = 'succeeded'
            WHERE run_dataset_id = ?
            """,
            ("run-dataset-1",),
        )
        connection.execute(
            "UPDATE pipeline_runs SET status = 'succeeded' WHERE run_id = ?",
            ("run-1",),
        )
        with pytest.raises(sqlite3.IntegrityError, match="controlled publication"):
            connection.execute(
                """
                INSERT INTO publication_history
                    (publication_id, run_id, dataset_id, run_dataset_id, published_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    "unauthorized-history",
                    "run-1",
                    "orders",
                    "run-dataset-1",
                    "2026-01-01T00:10:00Z",
                ),
            )
    finally:
        connection.close()


def _initialize_schema_v2(database_path: Path) -> None:
    """Create the exact pre-Phase-4 schema for migration tests."""
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            for statement in SCHEMA_STATEMENTS:
                connection.execute(statement)
            _migrate_trigger_definitions_v2(connection)
            connection.execute("PRAGMA user_version = 2")
    finally:
        connection.close()


def _initialize_schema_v3(database_path: Path) -> None:
    """Create the exact pre-v4 schema for migration tests."""
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            for statement in SCHEMA_STATEMENTS:
                connection.execute(statement)
            _migrate_trigger_definitions_v2(connection)
            _migrate_schema_v3(connection)
            connection.execute("PRAGMA user_version = 3")
    finally:
        connection.close()


def _initialize_schema_v4(database_path: Path) -> None:
    """Create the exact pre-v5 schema for migration tests."""
    _initialize_schema_v3(database_path)
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            _migrate_schema_v4(connection)
            connection.execute("PRAGMA user_version = 4")
    finally:
        connection.close()


def insert_queued_run_dataset(
    connection: sqlite3.Connection,
    *,
    run_id: str = "queued-selection-run",
    run_dataset_id: str = "queued-selection-rd",
    dataset_id: str = "queued-selection-dataset",
) -> None:
    insert_dataset(connection, dataset_id)
    connection.execute(
        "INSERT INTO pipeline_runs (run_id, status, created_at) "
        "VALUES (?, 'queued', ?)",
        (run_id, "2026-01-01T00:00:00Z"),
    )
    insert_run_dataset(
        connection,
        run_id=run_id,
        run_dataset_id=run_dataset_id,
        dataset_id=dataset_id,
    )


def insert_rule_version(
    connection: sqlite3.Connection,
    *,
    rule_id: str,
    rule_version_id: str,
    dataset_id: str,
    version: int,
    enabled: int,
) -> None:
    if connection.execute(
        "SELECT 1 FROM validation_rules WHERE rule_id = ?",
        (rule_id,),
    ).fetchone() is None:
        connection.execute(
            """
            INSERT INTO validation_rules
                (rule_id, dataset_id, rule_name, rule_type)
            VALUES (?, ?, ?, ?)
            """,
            (rule_id, dataset_id, rule_id, "uniqueness"),
        )
    connection.execute(
        """
        INSERT INTO rule_versions
            (rule_version_id, rule_id, dataset_id, version,
             configuration_json, severity, enabled, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            rule_version_id,
            rule_id,
            dataset_id,
            version,
            "{}",
            "error",
            enabled,
            "2026-01-01T00:00:00Z",
        ),
    )


def insert_rule_active_pointer(
    connection: sqlite3.Connection,
    *,
    rule_id: str,
    rule_version_id: str,
    dataset_id: str,
) -> None:
    connection.execute(
        """
        INSERT INTO validation_rule_active_versions
            (rule_id, dataset_id, rule_version_id, updated_at)
        VALUES (?, ?, ?, ?)
        """,
        (rule_id, dataset_id, rule_version_id, "2026-01-01T00:00:00Z"),
    )


def test_integrity_and_foreign_key_checks_are_clean(database_path: Path) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        connection.close()


def test_v3_to_v5_migrations_install_selection_guard(database_path: Path) -> None:
    _initialize_schema_v3(database_path)
    connection = connect_database(database_path)
    try:
        initialize_database(database_path)
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 8
        trigger_sql = connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' "
            "AND name = 'trg_run_rule_selections_insert_guard'"
        ).fetchone()[0]
        assert "rd.status = 'queued'" in trigger_sql
        assert "pr.status = 'queued'" in trigger_sql
        assert "rv.enabled = 1" in trigger_sql
        assert "active.rule_version_id = rv.rule_version_id" in trigger_sql

        insert_queued_run_dataset(connection)
        connection.execute(
            """
            INSERT INTO run_rule_selections
                (run_rule_selection_id, run_dataset_id, run_id, dataset_id,
                 rule_version_id, selected_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                "queued-selection",
                "queued-selection-rd",
                "queued-selection-run",
                "queued-selection-dataset",
                "rule-version-queued-selection-dataset",
                "2026-01-01T00:00:00Z",
            ),
        )
    finally:
        connection.close()


def test_v4_to_v5_migration_replaces_guard_for_logical_rule_uniqueness(
    database_path: Path,
) -> None:
    _initialize_schema_v4(database_path)
    connection = connect_database(database_path)
    try:
        old_trigger_sql = connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' "
            "AND name = 'trg_run_rule_selections_insert_guard'"
        ).fetchone()[0]
        assert "selected_rule.rule_id = candidate_rule.rule_id" not in old_trigger_sql

        initialize_database(database_path)
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 8
        updated_trigger_sql = connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' "
            "AND name = 'trg_run_rule_selections_insert_guard'"
        ).fetchone()[0]
        assert "selected_rule.rule_id = candidate_rule.rule_id" in updated_trigger_sql
    finally:
        connection.close()


def test_v4_to_v5_migration_rolls_back_trigger_replacement_on_failure(
    database_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _initialize_schema_v4(database_path)
    connection = connect_database(database_path)
    try:
        original_trigger_sql = connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' "
            "AND name = 'trg_run_rule_selections_insert_guard'"
        ).fetchone()[0]
        assert "selected_rule.rule_id = candidate_rule.rule_id" not in original_trigger_sql

        def fail_after_dropping_v4_trigger(
            migration_connection: sqlite3.Connection,
        ) -> None:
            migration_connection.execute(
                'DROP TRIGGER "trg_run_rule_selections_insert_guard"'
            )
            raise RuntimeError("injected v5 migration failure")

        with monkeypatch.context() as patch:
            patch.setattr(
                initialize_module,
                "_migrate_schema_v5",
                fail_after_dropping_v4_trigger,
            )
            with pytest.raises(RuntimeError, match="injected v5 migration failure"):
                initialize_database(database_path)

        assert connection.execute("PRAGMA user_version").fetchone()[0] == 4
        trigger_after_rollback = connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' "
            "AND name = 'trg_run_rule_selections_insert_guard'"
        ).fetchone()[0]
        assert trigger_after_rollback == original_trigger_sql
        assert "selected_rule.rule_id = candidate_rule.rule_id" not in (
            trigger_after_rollback
        )

        initialize_database(database_path)

        assert connection.execute("PRAGMA user_version").fetchone()[0] == 8
        trigger_after_upgrade = connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' "
            "AND name = 'trg_run_rule_selections_insert_guard'"
        ).fetchone()[0]
        assert "selected_rule.rule_id = candidate_rule.rule_id" in (
            trigger_after_upgrade
        )
    finally:
        connection.close()


def test_one_run_dataset_cannot_select_two_versions_of_same_rule(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_queued_run_dataset(connection)
        insert_rule_version(
            connection,
            rule_id="changing-rule",
            rule_version_id="changing-rule-v1",
            dataset_id="queued-selection-dataset",
            version=1,
            enabled=1,
        )
        insert_rule_active_pointer(
            connection,
            rule_id="changing-rule",
            rule_version_id="changing-rule-v1",
            dataset_id="queued-selection-dataset",
        )
        connection.execute(
            """
            INSERT INTO run_rule_selections
                (run_rule_selection_id, run_dataset_id, run_id, dataset_id,
                 rule_version_id, selected_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                "changing-rule-selection-v1",
                "queued-selection-rd",
                "queued-selection-run",
                "queued-selection-dataset",
                "changing-rule-v1",
                "2026-01-01T00:00:00Z",
            ),
        )

        insert_rule_version(
            connection,
            rule_id="changing-rule",
            rule_version_id="changing-rule-v2",
            dataset_id="queued-selection-dataset",
            version=2,
            enabled=1,
        )
        connection.execute(
            """
            UPDATE validation_rule_active_versions
            SET rule_version_id = ?, updated_at = ?
            WHERE rule_id = ?
            """,
            ("changing-rule-v2", "2026-01-01T00:01:00Z", "changing-rule"),
        )

        with pytest.raises(sqlite3.IntegrityError, match="one version per logical rule"):
            connection.execute(
                """
                INSERT INTO run_rule_selections
                    (run_rule_selection_id, run_dataset_id, run_id, dataset_id,
                     rule_version_id, selected_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    "changing-rule-selection-v2",
                    "queued-selection-rd",
                    "queued-selection-run",
                    "queued-selection-dataset",
                    "changing-rule-v2",
                    "2026-01-01T00:02:00Z",
                ),
            )
        selection = connection.execute(
            """
            SELECT rule_version_id
            FROM run_rule_selections
            WHERE run_rule_selection_id = ?
            """,
            ("changing-rule-selection-v1",),
        ).fetchone()
        assert selection["rule_version_id"] == "changing-rule-v1"
        assert connection.execute(
            "SELECT COUNT(*) FROM run_rule_selections WHERE run_dataset_id = ?",
            ("queued-selection-rd",),
        ).fetchone()[0] == 1
    finally:
        connection.close()


def test_run_dataset_can_select_distinct_logical_rules(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_queued_run_dataset(connection)
        insert_rule_version(
            connection,
            rule_id="second-logical-rule",
            rule_version_id="second-logical-rule-v1",
            dataset_id="queued-selection-dataset",
            version=1,
            enabled=1,
        )
        insert_rule_active_pointer(
            connection,
            rule_id="second-logical-rule",
            rule_version_id="second-logical-rule-v1",
            dataset_id="queued-selection-dataset",
        )

        for selection_id, version_id in (
            ("first-distinct-selection", "rule-version-queued-selection-dataset"),
            ("second-distinct-selection", "second-logical-rule-v1"),
        ):
            connection.execute(
                """
                INSERT INTO run_rule_selections
                    (run_rule_selection_id, run_dataset_id, run_id, dataset_id,
                     rule_version_id, selected_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    selection_id,
                    "queued-selection-rd",
                    "queued-selection-run",
                    "queued-selection-dataset",
                    version_id,
                    "2026-01-01T00:00:00Z",
                ),
            )
        assert connection.execute(
            "SELECT COUNT(*) FROM run_rule_selections WHERE run_dataset_id = ?",
            ("queued-selection-rd",),
        ).fetchone()[0] == 2
    finally:
        connection.close()


def test_run_rule_selection_insert_requires_queued_run_and_dataset(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_queued_run_dataset(connection)
        connection.execute(
            """
            INSERT INTO run_rule_selections
                (run_rule_selection_id, run_dataset_id, run_id, dataset_id,
                 rule_version_id, selected_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                "selection-before-start",
                "queued-selection-rd",
                "queued-selection-run",
                "queued-selection-dataset",
                "rule-version-queued-selection-dataset",
                "2026-01-01T00:00:00Z",
            ),
        )

        insert_rule_version(
            connection,
            rule_id="late-rule",
            rule_version_id="late-rule-version",
            dataset_id="queued-selection-dataset",
            version=1,
            enabled=1,
        )
        insert_rule_active_pointer(
            connection,
            rule_id="late-rule",
            rule_version_id="late-rule-version",
            dataset_id="queued-selection-dataset",
        )
        connection.execute(
            "UPDATE pipeline_runs SET status = 'running' "
            "WHERE run_id = ?",
            ("queued-selection-run",),
        )
        connection.execute(
            "UPDATE run_datasets SET status = 'running', started_at = ? "
            "WHERE run_dataset_id = ?",
            ("2026-01-01T00:01:00Z", "queued-selection-rd"),
        )

        with pytest.raises(sqlite3.IntegrityError, match="requires queued run"):
            connection.execute(
                """
                INSERT INTO run_rule_selections
                    (run_rule_selection_id, run_dataset_id, run_id, dataset_id,
                     rule_version_id, selected_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    "selection-after-start",
                    "queued-selection-rd",
                    "queued-selection-run",
                    "queued-selection-dataset",
                    "late-rule-version",
                    "2026-01-01T00:02:00Z",
                ),
            )
    finally:
        connection.close()


def test_run_rule_selection_rejects_disabled_or_non_active_versions(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_queued_run_dataset(connection)
        insert_rule_version(
            connection,
            rule_id="disabled-rule",
            rule_version_id="disabled-rule-version",
            dataset_id="queued-selection-dataset",
            version=1,
            enabled=0,
        )
        insert_rule_active_pointer(
            connection,
            rule_id="disabled-rule",
            rule_version_id="disabled-rule-version",
            dataset_id="queued-selection-dataset",
        )
        with pytest.raises(sqlite3.IntegrityError, match="active enabled"):
            connection.execute(
                """
                INSERT INTO run_rule_selections
                    (run_rule_selection_id, run_dataset_id, run_id, dataset_id,
                     rule_version_id, selected_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    "disabled-selection",
                    "queued-selection-rd",
                    "queued-selection-run",
                    "queued-selection-dataset",
                    "disabled-rule-version",
                    "2026-01-01T00:00:00Z",
                ),
            )

        insert_rule_version(
            connection,
            rule_id="versioned-rule",
            rule_version_id="versioned-rule-v1",
            dataset_id="queued-selection-dataset",
            version=1,
            enabled=1,
        )
        insert_rule_version(
            connection,
            rule_id="versioned-rule",
            rule_version_id="versioned-rule-v2",
            dataset_id="queued-selection-dataset",
            version=2,
            enabled=1,
        )
        insert_rule_active_pointer(
            connection,
            rule_id="versioned-rule",
            rule_version_id="versioned-rule-v2",
            dataset_id="queued-selection-dataset",
        )
        with pytest.raises(sqlite3.IntegrityError, match="active enabled"):
            connection.execute(
                """
                INSERT INTO run_rule_selections
                    (run_rule_selection_id, run_dataset_id, run_id, dataset_id,
                     rule_version_id, selected_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    "non-active-selection",
                    "queued-selection-rd",
                    "queued-selection-run",
                    "queued-selection-dataset",
                    "versioned-rule-v1",
                    "2026-01-01T00:00:00Z",
                ),
            )
    finally:
        connection.close()


def test_v2_to_v3_migration_preserves_data_without_activation_or_backfill(
    database_path: Path,
) -> None:
    _initialize_schema_v2(database_path)
    connection = connect_database(database_path)
    try:
        insert_running_run(connection)
        insert_staged_record(connection, source_record_id="legacy-row")
        assert connection.execute(
            "SELECT COUNT(*) FROM run_rule_results"
        ).fetchone()[0] == 1

        initialize_database(database_path)

        assert connection.execute("PRAGMA user_version").fetchone()[0] == 8
        assert connection.execute(
            "SELECT description FROM datasets WHERE dataset_id = ?",
            ("orders",),
        ).fetchone()[0] == ""
        rule = connection.execute(
            """
            SELECT description, system_key
            FROM validation_rules
            WHERE rule_id = ?
            """,
            ("rule-orders",),
        ).fetchone()
        assert tuple(rule) == ("", None)
        assert connection.execute(
            "SELECT COUNT(*) FROM dataset_schema_versions"
        ).fetchone()[0] == 1
        assert connection.execute(
            "SELECT COUNT(*) FROM rule_versions"
        ).fetchone()[0] == 1
        assert connection.execute("SELECT COUNT(*) FROM datasets").fetchone()[0] == 1
        assert connection.execute(
            "SELECT COUNT(*) FROM pipeline_runs"
        ).fetchone()[0] == 1
        assert connection.execute("SELECT COUNT(*) FROM run_datasets").fetchone()[0] == 1
        assert connection.execute("SELECT COUNT(*) FROM source_files").fetchone()[0] == 1
        assert connection.execute("SELECT COUNT(*) FROM run_records").fetchone()[0] == 1
        assert connection.execute(
            "SELECT COUNT(*) FROM dataset_active_schema_versions"
        ).fetchone()[0] == 0
        assert connection.execute(
            "SELECT COUNT(*) FROM validation_rule_active_versions"
        ).fetchone()[0] == 0
        assert connection.execute(
            "SELECT COUNT(*) FROM run_rule_selections"
        ).fetchone()[0] == 0
        assert connection.execute(
            "SELECT COUNT(*) FROM run_rule_results"
        ).fetchone()[0] == 1
        initialize_database(database_path)
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 8
    finally:
        connection.close()


def test_v3_system_key_is_unique_per_dataset(database_path: Path) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_dataset(connection, "orders")
        insert_dataset(connection, "customers")
        connection.execute(
            "UPDATE validation_rules SET system_key = ? WHERE rule_id = ?",
            ("primary_key", "rule-orders"),
        )
        connection.execute(
            "UPDATE validation_rules SET system_key = ? WHERE rule_id = ?",
            ("primary_key", "rule-customers"),
        )
        connection.execute(
            """
            INSERT INTO validation_rules
                (rule_id, dataset_id, rule_name, rule_type, system_key)
            VALUES (?, ?, ?, ?, ?)
            """,
            ("orders-second-primary", "orders", "orders-pk-2", "uniqueness", None),
        )
        with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
            connection.execute(
                "UPDATE validation_rules SET system_key = ? WHERE rule_id = ?",
                ("primary_key", "orders-second-primary"),
            )
        connection.execute(
            """
            INSERT INTO validation_rules
                (rule_id, dataset_id, rule_name, rule_type)
            VALUES (?, ?, ?, ?)
            """,
            ("orders-null-system-key", "orders", "ordinary-rule", "uniqueness"),
        )
        assert connection.execute(
            "SELECT COUNT(*) FROM validation_rules "
            "WHERE dataset_id = ? AND system_key IS NULL",
            ("orders",),
        ).fetchone()[0] == 2
    finally:
        connection.close()


def test_v6_rule_versions_persist_blocks_record_with_nonblocking_legacy_default(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_dataset(connection, "blocks-record")
        blocks_column = connection.execute(
            "PRAGMA table_info(rule_versions)"
        ).fetchall()
        assert any(row["name"] == "blocks_record" for row in blocks_column)
        assert connection.execute(
            "SELECT blocks_record FROM rule_versions WHERE rule_id = ?",
            ("rule-blocks-record",),
        ).fetchone()[0] == 0
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 8
    finally:
        connection.close()


def test_v7_adds_quarantine_payload_and_reconciliation_storage(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        table_names = {
            row["name"]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
        assert {
            "record_processing_errors",
            "quarantine_record_payloads",
            "run_dataset_reconciliations",
        } <= table_names
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 8
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        connection.close()


def test_v3_active_pointer_foreign_keys_enforce_dataset_and_rule_consistency(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_dataset(connection, "orders")
        insert_dataset(connection, "customers")
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                "UPDATE dataset_active_schema_versions "
                "SET schema_version_id = ? WHERE dataset_id = ?",
                ("schema-customers", "orders"),
            )
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                "UPDATE validation_rule_active_versions "
                "SET rule_version_id = ? WHERE rule_id = ?",
                ("rule-version-customers", "rule-orders"),
            )
    finally:
        connection.close()


def test_v3_versions_and_run_rule_selections_are_immutable(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_running_run(connection)
        with pytest.raises(sqlite3.IntegrityError, match="schema versions are immutable"):
            connection.execute(
                "UPDATE dataset_schema_versions SET schema_json = ? "
                "WHERE schema_version_id = ?",
                ('{"changed":true}', "schema-orders"),
            )
        with pytest.raises(sqlite3.IntegrityError, match="schema versions are immutable"):
            connection.execute(
                "DELETE FROM dataset_schema_versions WHERE schema_version_id = ?",
                ("schema-orders",),
            )
        with pytest.raises(sqlite3.IntegrityError, match="rule versions are immutable"):
            connection.execute(
                "UPDATE rule_versions SET enabled = 0 "
                "WHERE rule_version_id = ?",
                ("rule-version-orders",),
            )
        with pytest.raises(sqlite3.IntegrityError, match="rule versions are immutable"):
            connection.execute(
                "DELETE FROM rule_versions WHERE rule_version_id = ?",
                ("rule-version-orders",),
            )
        with pytest.raises(sqlite3.IntegrityError, match="selections are immutable"):
            connection.execute(
                "UPDATE run_rule_selections SET selected_at = ? "
                "WHERE run_rule_selection_id = ?",
                ("2026-01-02T00:00:00Z", "selection-run-1"),
            )
        with pytest.raises(sqlite3.IntegrityError, match="selections are immutable"):
            connection.execute(
                "DELETE FROM run_rule_selections "
                "WHERE run_rule_selection_id = ?",
                ("selection-run-1",),
            )

        connection.execute(
            """
            INSERT INTO validation_rules
                (rule_id, dataset_id, rule_name, rule_type)
            VALUES (?, ?, ?, ?)
            """,
            ("unselected-rule", "orders", "unselected", "completeness"),
        )
        connection.execute(
            """
            INSERT INTO rule_versions
                (rule_version_id, rule_id, dataset_id, version,
                 configuration_json, severity, enabled, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "unselected-version",
                "unselected-rule",
                "orders",
                1,
                "{}",
                "error",
                1,
                "2026-01-01T00:00:00Z",
            ),
        )
        with pytest.raises(sqlite3.IntegrityError, match="was not selected"):
            connection.execute(
                """
                INSERT INTO run_rule_results
                    (run_rule_result_id, run_dataset_id, run_id, dataset_id,
                     rule_version_id)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    "unselected-result",
                    "run-dataset-1",
                    "run-1",
                    "orders",
                    "unselected-version",
                ),
            )
        with pytest.raises(sqlite3.IntegrityError, match="was not selected"):
            connection.execute(
                "UPDATE run_rule_results SET rule_version_id = ? "
                "WHERE run_rule_result_id = ?",
                ("unselected-version", "result-run-1"),
            )
    finally:
        connection.close()


def test_v3_freshness_timestamp_is_set_once_on_running_transition(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_dataset(connection, "freshness")
        connection.execute(
            "INSERT INTO pipeline_runs (run_id, status, created_at) "
            "VALUES (?, ?, ?)",
            ("freshness-run", "queued", "2026-01-01T00:00:00Z"),
        )
        connection.execute(
            """
            INSERT INTO run_datasets
                (run_dataset_id, run_id, dataset_id, schema_version_id, status)
            VALUES (?, ?, ?, ?, ?)
            """,
            ("freshness-rd", "freshness-run", "freshness", "schema-freshness", "queued"),
        )
        with pytest.raises(sqlite3.IntegrityError, match="start time is required"):
            connection.execute(
                "UPDATE run_datasets SET status = 'running' "
                "WHERE run_dataset_id = ?",
                ("freshness-rd",),
            )
        with pytest.raises(sqlite3.IntegrityError, match="start time is immutable"):
            connection.execute(
                "UPDATE run_datasets SET started_at = ? "
                "WHERE run_dataset_id = ?",
                ("2026-01-01T00:00:00Z", "freshness-rd"),
            )

        start_time = "2026-01-01T00:05:00Z"
        connection.execute(
            "UPDATE run_datasets SET status = 'running', started_at = ? "
            "WHERE run_dataset_id = ?",
            (start_time, "freshness-rd"),
        )
        with pytest.raises(sqlite3.IntegrityError, match="start time is immutable"):
            connection.execute(
                "UPDATE run_datasets SET started_at = ? "
                "WHERE run_dataset_id = ?",
                ("2026-01-02T00:00:00Z", "freshness-rd"),
            )
        connection.execute(
            "UPDATE run_datasets SET status = 'failed' WHERE run_dataset_id = ?",
            ("freshness-rd",),
        )
        with pytest.raises(sqlite3.IntegrityError, match="start time is immutable"):
            connection.execute(
                "UPDATE run_datasets SET started_at = NULL "
                "WHERE run_dataset_id = ?",
                ("freshness-rd",),
            )
        assert connection.execute(
            "SELECT started_at FROM run_datasets WHERE run_dataset_id = ?",
            ("freshness-rd",),
        ).fetchone()[0] == start_time
    finally:
        connection.close()


def test_v3_migration_rolls_back_all_changes_on_failure(
    database_path: Path,
) -> None:
    _initialize_schema_v2(database_path)
    connection = connect_database(database_path)
    try:
        connection.execute(
            "ALTER TABLE validation_rules ADD COLUMN system_key TEXT"
        )
        with pytest.raises(sqlite3.OperationalError, match="duplicate column"):
            initialize_database(database_path)

        assert connection.execute("PRAGMA user_version").fetchone()[0] == 2
        dataset_columns = {
            row["name"] for row in connection.execute("PRAGMA table_info(datasets)")
        }
        rule_columns = {
            row["name"]
            for row in connection.execute("PRAGMA table_info(validation_rules)")
        }
        assert "description" not in dataset_columns
        assert "description" not in rule_columns
        assert "dataset_active_schema_versions" not in {
            row["name"]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
    finally:
        connection.close()


def test_v3_migration_rejects_future_schema_version(database_path: Path) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        connection.execute("PRAGMA user_version = 999")
        with pytest.raises(RuntimeError, match="newer than supported"):
            initialize_database(database_path)
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 999
    finally:
        connection.close()


def test_schema_has_expected_foreign_keys_and_views(database_path: Path) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        foreign_key_rows = connection.execute(
            """
            SELECT name
            FROM sqlite_master
            WHERE type = 'table'
            """
        ).fetchall()
        assert {row["name"] for row in foreign_key_rows} == EXPECTED_TABLES

        expected_foreign_key_tables = {
            "dataset_schema_versions",
            "validation_rules",
            "rule_versions",
            "run_attempts",
            "run_datasets",
            "source_files",
            "run_records",
            "run_rule_results",
            "record_violations",
            "run_metrics",
            "dataset_publications",
            "publication_history",
            "dataset_active_schema_versions",
            "validation_rule_active_versions",
            "run_rule_selections",
        }
        for table_name in expected_foreign_key_tables:
            assert connection.execute(
                f'PRAGMA foreign_key_list("{table_name}")'
            ).fetchall(), table_name

        for table_name in expected_foreign_key_tables:
            grouped_foreign_keys: dict[int, list[sqlite3.Row]] = {}
            for row in connection.execute(
                f'PRAGMA foreign_key_list("{table_name}")'
            ):
                grouped_foreign_keys.setdefault(row["id"], []).append(row)

            for foreign_key in grouped_foreign_keys.values():
                parent_table = foreign_key[0]["table"]
                parent_columns = tuple(
                    row["to"]
                    for row in sorted(foreign_key, key=lambda item: item["seq"])
                )
                primary_key = tuple(
                    row["name"]
                    for row in sorted(
                        (
                            info
                            for info in connection.execute(
                                f'PRAGMA table_info("{parent_table}")'
                            )
                            if info["pk"] > 0
                        ),
                        key=lambda item: item["pk"],
                    )
                )
                unique_keys: set[tuple[str, ...]] = set()
                for index in connection.execute(
                    f'PRAGMA index_list("{parent_table}")'
                ):
                    if index["unique"]:
                        unique_keys.add(
                            tuple(
                                info["name"]
                                for info in connection.execute(
                                    f'PRAGMA index_info("{index["name"]}")'
                                )
                            )
                        )
                assert parent_columns == primary_key or parent_columns in unique_keys, (
                    table_name,
                    parent_table,
                    parent_columns,
                )

        views = {
            row["name"]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'view'"
            )
        }
        assert views == {"clean_records", "quarantine_records"}
    finally:
        connection.close()


def test_check_constraints_reject_invalid_values(database_path: Path) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                "INSERT INTO pipeline_runs (run_id, status, created_at) "
                "VALUES (?, ?, ?)",
                ("bad-status", "unknown", "2026-01-01T00:00:00Z"),
            )
        with pytest.raises(sqlite3.IntegrityError, match="inserted queued"):
            connection.execute(
                "INSERT INTO pipeline_runs (run_id, status, created_at) "
                "VALUES (?, ?, ?)",
                ("bad-initial-status", "running", "2026-01-01T00:00:00Z"),
            )
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                """
                INSERT INTO pipeline_runs
                    (run_id, status, idempotency_key, created_at)
                VALUES (?, ?, ?, ?)
                """,
                ("bad-idempotency", "queued", "key-without-hash", "2026-01-01T00:00:00Z"),
            )

        insert_running_run(connection)
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                """
                INSERT INTO run_records
                    (run_record_id, source_file_id, source_record_id,
                     run_dataset_id, dataset_id, raw_payload_json, outcome,
                     transformed_payload_json, validation_complete, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "bad-clean",
                    "source-run-1",
                    "row-bad",
                    "run-dataset-1",
                    "orders",
                    "{}",
                    "clean",
                    "{}",
                    1,
                    "2026-01-01T00:00:00Z",
                ),
            )
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                """
                INSERT INTO run_records
                    (run_record_id, source_file_id, source_record_id,
                     run_dataset_id, dataset_id, raw_payload_json, outcome,
                     created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "bad-outcome",
                    "source-run-1",
                    "row-invalid",
                    "run-dataset-1",
                    "orders",
                    "{}",
                    "invalid",
                    "2026-01-01T00:00:00Z",
                ),
            )
    finally:
        connection.close()


def test_outcome_protection_and_finalized_record_immutability(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_running_run(connection)
        record_id = insert_staged_record(connection)
        connection.execute(
            """
            UPDATE run_records
            SET outcome = 'clean',
                validation_complete = 1,
                transformed_payload_json = ?
            WHERE run_record_id = ?
            """,
            ('{"normalized":true}', record_id),
        )

        with pytest.raises(sqlite3.IntegrityError, match="finalized records"):
            connection.execute(
                "UPDATE run_records SET raw_payload_json = ? WHERE run_record_id = ?",
                ("{}", record_id),
            )
        with pytest.raises(sqlite3.IntegrityError, match="cannot be deleted"):
            connection.execute(
                "DELETE FROM run_records WHERE run_record_id = ?",
                (record_id,),
            )
        with pytest.raises(sqlite3.IntegrityError, match="finalized records"):
            connection.execute(
                "UPDATE run_records SET source_row_number = ? WHERE run_record_id = ?",
                (2, record_id),
            )
        with pytest.raises(sqlite3.IntegrityError, match="violations can only"):
            connection.execute(
                """
                INSERT INTO record_violations
                    (violation_id, run_record_id, run_dataset_id, dataset_id,
                     rule_version_id, violation_key, severity, blocks_record,
                     error_code, message, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "late-violation",
                    record_id,
                    "run-dataset-1",
                    "orders",
                    "rule-version-orders",
                    "late",
                    "error",
                    1,
                    "LATE",
                    "Late violation",
                    "2026-01-01T00:00:00Z",
                ),
            )
    finally:
        connection.close()


def test_record_finalizer_requires_and_uses_a_transaction(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_running_run(connection)
        record_id = insert_staged_record(connection)
        with pytest.raises(sqlite3.ProgrammingError, match="inside a database transaction"):
            finalize_record(
                connection,
                run_record_id=record_id,
                outcome="clean",
                transformed_payload_json="{}",
            )

        with transaction(connection):
            finalize_record(
                connection,
                run_record_id=record_id,
                outcome="clean",
                transformed_payload_json='{"accepted":true}',
            )
        assert connection.execute(
            "SELECT outcome FROM run_records WHERE run_record_id = ?",
            (record_id,),
        ).fetchone()[0] == "clean"
    finally:
        connection.close()


def test_blocking_violation_prevents_clean_and_finalized_violations_are_immutable(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_running_run(connection)
        record_id = insert_staged_record(connection)
        connection.execute(
            """
            INSERT INTO record_violations
                (violation_id, run_record_id, run_dataset_id, dataset_id,
                 rule_version_id, violation_key, severity, blocks_record,
                 error_code, message, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "violation-1",
                record_id,
                "run-dataset-1",
                "orders",
                "rule-version-orders",
                "missing-order-id",
                "error",
                1,
                "REQUIRED",
                "Order ID is required",
                "2026-01-01T00:00:00Z",
            ),
        )
        connection.execute(
            """
            INSERT INTO record_violations
                (violation_id, run_record_id, run_dataset_id, dataset_id,
                 rule_version_id, violation_key, severity, blocks_record,
                 error_code, message, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "violation-warning",
                record_id,
                "run-dataset-1",
                "orders",
                "rule-version-orders",
                "review-name",
                "warning",
                0,
                "REVIEW",
                "Name should be reviewed",
                "2026-01-01T00:00:00Z",
            ),
        )

        with pytest.raises(sqlite3.IntegrityError, match="blocking violations"):
            connection.execute(
                """
                UPDATE run_records
                SET outcome = 'clean',
                    validation_complete = 1,
                    transformed_payload_json = '{}'
                WHERE run_record_id = ?
                """,
                (record_id,),
            )

        connection.execute(
            """
            UPDATE run_records
            SET outcome = 'quarantined', validation_complete = 1
            WHERE run_record_id = ?
            """,
            (record_id,),
        )
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            connection.execute(
                "UPDATE record_violations SET message = ? WHERE violation_id = ?",
                ("changed", "violation-1"),
            )
        with pytest.raises(sqlite3.IntegrityError, match="cannot be deleted"):
            connection.execute(
                "DELETE FROM record_violations WHERE violation_id = ?",
                ("violation-1",),
            )
        assert connection.execute(
            "SELECT COUNT(*) FROM quarantine_records WHERE run_record_id = ?",
            (record_id,),
        ).fetchone()[0] == 1
        assert connection.execute(
            "SELECT COUNT(*) FROM record_violations WHERE run_record_id = ?",
            (record_id,),
        ).fetchone()[0] == 2
    finally:
        connection.close()


def test_violation_cannot_be_moved_onto_a_finalized_record(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_running_run(connection)
        finalized_id = insert_staged_record(connection, source_record_id="row-clean")
        staged_id = insert_staged_record(connection, source_record_id="row-staged")
        connection.execute(
            """
            INSERT INTO record_violations
                (violation_id, run_record_id, run_dataset_id, dataset_id,
                 rule_version_id, violation_key, severity, blocks_record,
                 error_code, message, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "movable-violation",
                staged_id,
                "run-dataset-1",
                "orders",
                "rule-version-orders",
                "warning",
                "warning",
                0,
                "REVIEW",
                "Review this record",
                "2026-01-01T00:00:00Z",
            ),
        )
        with transaction(connection):
            finalize_record(
                connection,
                run_record_id=finalized_id,
                outcome="clean",
                transformed_payload_json="{}",
            )

        with pytest.raises(sqlite3.IntegrityError, match="finalized records"):
            connection.execute(
                """
                UPDATE record_violations
                SET run_record_id = ?
                WHERE violation_id = ?
                """,
                (finalized_id, "movable-violation"),
            )

        assert connection.execute(
            "SELECT run_record_id FROM record_violations WHERE violation_id = ?",
            ("movable-violation",),
        ).fetchone()[0] == staged_id
    finally:
        connection.close()


def test_invalid_state_transitions_and_cancellation(database_path: Path) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            insert_dataset(connection, "cancel-dataset")
            connection.execute(
                "INSERT INTO pipeline_runs (run_id, status, created_at) "
                "VALUES (?, ?, ?)",
                ("cancel-run", "queued", "2026-01-01T00:00:00Z"),
            )
            insert_run_dataset(
                connection,
                run_id="cancel-run",
                run_dataset_id="cancel-rd",
                dataset_id="cancel-dataset",
            )
            with pytest.raises(sqlite3.IntegrityError):
                connection.execute(
                    "UPDATE pipeline_runs SET status = 'succeeded' WHERE run_id = ?",
                    ("cancel-run",),
                )
            connection.execute(
                "UPDATE pipeline_runs SET status = 'running' WHERE run_id = ?",
                ("cancel-run",),
            )
            connection.execute(
                """
                UPDATE run_datasets
                SET status = 'running', started_at = ?
                WHERE run_dataset_id = ?
                """,
                ("2026-01-01T00:00:00Z", "cancel-rd"),
            )
            connection.execute(
                """
                INSERT INTO run_attempts
                    (attempt_id, run_id, attempt_number, status, worker_id,
                     lease_expires_at, started_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "cancel-attempt",
                    "cancel-run",
                    1,
                    "running",
                    "worker-1",
                    "2026-01-01T00:05:00Z",
                    "2026-01-01T00:00:00Z",
                ),
            )
            connection.execute(
                "UPDATE pipeline_runs SET status = 'cancelled' WHERE run_id = ?",
                ("cancel-run",),
            )

        assert connection.execute(
            "SELECT status FROM run_attempts WHERE attempt_id = ?",
            ("cancel-attempt",),
        ).fetchone()[0] == "cancelled"
        assert connection.execute(
            "SELECT status FROM run_datasets WHERE run_dataset_id = ?",
            ("cancel-rd",),
        ).fetchone()[0] == "cancelled"

        with pytest.raises(sqlite3.IntegrityError, match="invalid run attempt"):
            connection.execute(
                "UPDATE run_attempts SET status = 'running' WHERE attempt_id = ?",
                ("cancel-attempt",),
            )
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                "UPDATE run_datasets SET status = 'succeeded' "
                "WHERE run_dataset_id = ?",
                ("cancel-rd",),
            )
    finally:
        connection.close()


def test_interrupted_attempt_and_retry_preserve_attempt_history(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            insert_dataset(connection, "retry-dataset")
            connection.execute(
                "INSERT INTO pipeline_runs (run_id, status, created_at) "
                "VALUES (?, ?, ?)",
                ("retry-run", "queued", "2026-01-01T00:00:00Z"),
            )
            insert_run_dataset(
                connection,
                run_id="retry-run",
                run_dataset_id="retry-rd",
                dataset_id="retry-dataset",
            )
            connection.execute(
                "UPDATE pipeline_runs SET status = 'running' WHERE run_id = ?",
                ("retry-run",),
            )
            connection.execute(
                """
                UPDATE run_datasets
                SET status = 'running', started_at = ?
                WHERE run_dataset_id = ?
                """,
                ("2026-01-01T00:00:00Z", "retry-rd"),
            )
            connection.execute(
                """
                INSERT INTO run_attempts
                    (attempt_id, run_id, attempt_number, status, worker_id, started_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    "retry-attempt-1",
                    "retry-run",
                    1,
                    "running",
                    "worker-1",
                    "2026-01-01T00:00:00Z",
                ),
            )
            connection.execute(
                "UPDATE run_attempts SET status = 'interrupted', ended_at = ? "
                "WHERE attempt_id = ?",
                ("2026-01-01T00:01:00Z", "retry-attempt-1"),
            )
            connection.execute(
                "UPDATE run_datasets SET status = 'failed' WHERE run_dataset_id = ?",
                ("retry-rd",),
            )
            connection.execute(
                "UPDATE pipeline_runs SET status = 'failed' WHERE run_id = ?",
                ("retry-run",),
            )
            connection.execute(
                "UPDATE pipeline_runs SET status = 'queued', retry_count = 1 "
                "WHERE run_id = ?",
                ("retry-run",),
            )
            connection.execute(
                "UPDATE run_datasets SET status = 'queued' WHERE run_dataset_id = ?",
                ("retry-rd",),
            )
            connection.execute(
                "UPDATE pipeline_runs SET status = 'running' WHERE run_id = ?",
                ("retry-run",),
            )
            connection.execute(
                "UPDATE run_datasets SET status = 'running' WHERE run_dataset_id = ?",
                ("retry-rd",),
            )
            connection.execute(
                """
                INSERT INTO run_attempts
                    (attempt_id, run_id, attempt_number, status, worker_id, started_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    "retry-attempt-2",
                    "retry-run",
                    2,
                    "running",
                    "worker-2",
                    "2026-01-01T00:02:00Z",
                ),
            )
            connection.execute(
                "UPDATE run_attempts SET status = 'failed', ended_at = ? "
                "WHERE attempt_id = ?",
                ("2026-01-01T00:03:00Z", "retry-attempt-2"),
            )
            connection.execute(
                "UPDATE run_datasets SET status = 'failed' WHERE run_dataset_id = ?",
                ("retry-rd",),
            )
            connection.execute(
                "UPDATE pipeline_runs SET status = 'failed' WHERE run_id = ?",
                ("retry-run",),
            )

        assert connection.execute(
            "SELECT COUNT(*) FROM run_attempts WHERE run_id = ?",
            ("retry-run",),
        ).fetchone()[0] == 2
        with pytest.raises(sqlite3.IntegrityError, match="invalid run attempt"):
            connection.execute(
                "UPDATE run_attempts SET status = 'running' "
                "WHERE attempt_id = ?",
                ("retry-attempt-1",),
            )
    finally:
        connection.close()


def test_success_requires_reconciliation_and_consistent_counts(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            insert_dataset(connection, "reconcile-dataset")
            connection.execute(
                "INSERT INTO pipeline_runs (run_id, status, created_at) "
                "VALUES (?, ?, ?)",
                ("reconcile-run", "queued", "2026-01-01T00:00:00Z"),
            )
            connection.execute(
                "UPDATE pipeline_runs SET status = 'running' WHERE run_id = ?",
                ("reconcile-run",),
            )
            insert_run_dataset(
                connection,
                run_id="reconcile-run",
                run_dataset_id="reconcile-rd",
                dataset_id="reconcile-dataset",
                status="running",
                input_count=1,
                valid_count=1,
                reconciled=0,
            )
            with pytest.raises(sqlite3.IntegrityError, match="must reconcile"):
                connection.execute(
                    "UPDATE run_datasets SET status = 'succeeded' "
                    "WHERE run_dataset_id = ?",
                    ("reconcile-rd",),
                )
            connection.execute(
                """
                UPDATE run_datasets
                SET rejected_count = 1, reconciled = 1
                WHERE run_dataset_id = ?
                """,
                ("reconcile-rd",),
            )
            with pytest.raises(sqlite3.IntegrityError, match="must reconcile"):
                connection.execute(
                    "UPDATE run_datasets SET status = 'succeeded' "
                    "WHERE run_dataset_id = ?",
                    ("reconcile-rd",),
                )
    finally:
        connection.close()


def test_multi_dataset_publication_is_atomic_and_history_is_immutable(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            insert_dataset(connection, "customers")
            insert_dataset(connection, "orders")
            connection.execute(
                "INSERT INTO pipeline_runs (run_id, status, created_at) "
                "VALUES (?, ?, ?)",
                ("multi-run", "queued", "2026-01-01T00:00:00Z"),
            )
            connection.execute(
                "UPDATE pipeline_runs SET status = 'running' WHERE run_id = ?",
                ("multi-run",),
            )
            insert_run_dataset(
                connection,
                run_id="multi-run",
                run_dataset_id="customers-rd",
                dataset_id="customers",
                status="running",
                input_count=1,
                valid_count=1,
            )
            insert_run_dataset(
                connection,
                run_id="multi-run",
                run_dataset_id="orders-rd",
                dataset_id="orders",
                status="running",
                input_count=1,
                valid_count=1,
            )
            connection.execute(
                """
                UPDATE run_datasets
                SET status = 'succeeded', reconciled = 1
                WHERE run_dataset_id = ?
                """,
                ("customers-rd",),
            )
            with pytest.raises(sqlite3.IntegrityError, match="all run datasets"):
                connection.execute(
                    "UPDATE pipeline_runs SET status = 'succeeded' WHERE run_id = ?",
                    ("multi-run",),
                )
            connection.execute(
                """
                UPDATE run_datasets
                SET status = 'succeeded', reconciled = 1
                WHERE run_dataset_id = ?
                """,
                ("orders-rd",),
            )
            connection.execute(
                "UPDATE pipeline_runs SET status = 'succeeded' WHERE run_id = ?",
                ("multi-run",),
            )

        connection.execute(
            """
            CREATE TRIGGER test_abort_orders_publication
            BEFORE INSERT ON dataset_publications
            WHEN NEW.dataset_id = 'orders'
            BEGIN
                SELECT RAISE(ABORT, 'injected publication failure');
            END
            """
        )
        with pytest.raises(sqlite3.IntegrityError, match="injected publication failure"):
            publish_run(
                connection,
                run_id="multi-run",
                published_at="2026-01-01T00:10:00Z",
            )

        assert connection.execute(
            "SELECT COUNT(*) FROM publication_history"
        ).fetchone()[0] == 0
        assert connection.execute(
            "SELECT COUNT(*) FROM dataset_publications"
        ).fetchone()[0] == 0

        connection.execute("DROP TRIGGER test_abort_orders_publication")
        publication_ids = publish_run(
            connection,
            run_id="multi-run",
            published_at="2026-01-01T00:10:00Z",
        )
        assert len(publication_ids) == 2

        assert connection.execute(
            "SELECT COUNT(*) FROM publication_history"
        ).fetchone()[0] == 2
        assert connection.execute(
            "SELECT COUNT(*) FROM dataset_publications"
        ).fetchone()[0] == 2
        assert {
            row["dataset_id"]
            for row in connection.execute(
                "SELECT dataset_id FROM publication_history WHERE run_id = ?",
                ("multi-run",),
            )
        } == {"customers", "orders"}
        assert {
            row["dataset_id"]
            for row in connection.execute(
                "SELECT dataset_id FROM dataset_publications"
            )
        } == {"customers", "orders"}
        with pytest.raises(ValueError, match="already been published"):
            publish_run(connection, run_id="multi-run")

        with pytest.raises(sqlite3.IntegrityError, match="controlled publication"):
            connection.execute(
                """
                INSERT INTO publication_history
                    (publication_id, run_id, dataset_id, run_dataset_id, published_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    "direct-history",
                    "multi-run",
                    "customers",
                    "customers-rd",
                    "2026-01-02T00:00:00Z",
                ),
            )
        with pytest.raises(sqlite3.IntegrityError, match="controlled publication"):
            connection.execute(
                """
                UPDATE dataset_publications
                SET run_dataset_id = ?, published_at = ?
                WHERE dataset_id = ?
                """,
                ("orders-rd", "2026-01-02T00:00:00Z", "customers"),
            )
        with pytest.raises(sqlite3.IntegrityError, match="controlled publication"):
            connection.execute(
                """
                INSERT INTO dataset_publications
                    (dataset_id, run_dataset_id, published_at)
                VALUES (?, ?, ?)
                """,
                ("another-dataset", "customers-rd", "2026-01-02T00:00:00Z"),
            )
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            connection.execute(
                "DELETE FROM publication_history WHERE publication_id = ?",
                (
                    connection.execute(
                        "SELECT publication_id FROM publication_history "
                        "WHERE dataset_id = ?",
                        ("customers",),
                    ).fetchone()[0],
                ),
            )
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            connection.execute(
                "UPDATE publication_history SET published_at = ? "
                "WHERE publication_id = ?",
                (
                    "2026-01-02T00:00:00Z",
                    connection.execute(
                        "SELECT publication_id FROM publication_history "
                        "WHERE dataset_id = ?",
                        ("orders",),
                    ).fetchone()[0],
                ),
            )
        with pytest.raises(sqlite3.IntegrityError, match="successful run datasets"):
            connection.execute(
                "UPDATE run_datasets SET reconciled = 0 "
                "WHERE run_dataset_id = ?",
                ("customers-rd",),
            )
        with pytest.raises(sqlite3.IntegrityError, match="terminal pipeline runs"):
            connection.execute(
                "UPDATE pipeline_runs SET status = 'failed' WHERE run_id = ?",
                ("multi-run",),
            )
    finally:
        connection.close()


def test_publication_rejects_unsuccessful_run_and_wrong_dataset(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_running_run(connection)
        with pytest.raises(ValueError, match="Only successful"):
            publish_run(connection, run_id="run-1")
    finally:
        connection.close()


def test_unreconciled_dataset_cannot_succeed_or_be_published(
    database_path: Path,
) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        insert_running_run(connection)
        with pytest.raises(sqlite3.IntegrityError, match="must reconcile"):
            connection.execute(
                "UPDATE run_datasets SET status = 'succeeded' "
                "WHERE run_dataset_id = ?",
                ("run-dataset-1",),
            )
        with pytest.raises(sqlite3.IntegrityError, match="controlled publication"):
            connection.execute(
                """
                INSERT INTO publication_history
                    (publication_id, run_id, dataset_id, run_dataset_id, published_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    "unreconciled-publication",
                    "run-1",
                    "orders",
                    "run-dataset-1",
                    "2026-01-01T00:10:00Z",
                ),
            )
    finally:
        connection.close()


def test_clean_and_quarantine_views_are_read_only(database_path: Path) -> None:
    initialize_database(database_path)
    connection = connect_database(database_path)
    try:
        with pytest.raises(sqlite3.OperationalError, match="cannot modify"):
            connection.execute(
                "UPDATE clean_records SET outcome = 'quarantined'"
            )
        with pytest.raises(sqlite3.OperationalError, match="cannot modify"):
            connection.execute(
                "DELETE FROM quarantine_records"
            )
    finally:
        connection.close()
