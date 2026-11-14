"""Idempotent SQLite schema initialization."""

import sqlite3
from pathlib import Path

from app.database.connection import connect_database, transaction

SCHEMA_VERSION = 8
TRIGGERS_RECREATED_IN_V2 = (
    "trg_run_records_finalized_immutable",
    "trg_run_records_finalized_delete",
    "trg_record_violations_finalized_update",
    "trg_publication_history_insert_guard",
    "trg_dataset_publication_insert_guard",
    "trg_dataset_publication_update_guard",
)

SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS datasets (
        dataset_id TEXT PRIMARY KEY,
        dataset_name TEXT NOT NULL UNIQUE,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dataset_schema_versions (
        schema_version_id TEXT PRIMARY KEY,
        dataset_id TEXT NOT NULL,
        version INTEGER NOT NULL CHECK (version > 0),
        schema_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        UNIQUE (dataset_id, version),
        UNIQUE (schema_version_id, dataset_id),
        FOREIGN KEY (dataset_id)
            REFERENCES datasets (dataset_id) ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS validation_rules (
        rule_id TEXT PRIMARY KEY,
        dataset_id TEXT NOT NULL,
        rule_name TEXT NOT NULL,
        rule_type TEXT NOT NULL CHECK (
            rule_type IN (
                'completeness', 'uniqueness', 'referential_integrity',
                'range', 'freshness', 'custom'
            )
        ),
        UNIQUE (dataset_id, rule_name),
        UNIQUE (rule_id, dataset_id),
        FOREIGN KEY (dataset_id)
            REFERENCES datasets (dataset_id) ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS rule_versions (
        rule_version_id TEXT PRIMARY KEY,
        rule_id TEXT NOT NULL,
        dataset_id TEXT NOT NULL,
        version INTEGER NOT NULL CHECK (version > 0),
        configuration_json TEXT NOT NULL,
        severity TEXT NOT NULL,
        enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
        reference_dataset_id TEXT,
        created_at TEXT NOT NULL,
        UNIQUE (rule_id, version),
        UNIQUE (rule_version_id, dataset_id),
        UNIQUE (rule_version_id, dataset_id, reference_dataset_id),
        FOREIGN KEY (rule_id, dataset_id)
            REFERENCES validation_rules (rule_id, dataset_id)
            ON DELETE RESTRICT,
        FOREIGN KEY (reference_dataset_id)
            REFERENCES datasets (dataset_id) ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS pipeline_runs (
        run_id TEXT PRIMARY KEY,
        status TEXT NOT NULL CHECK (
            status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')
        ),
        idempotency_key TEXT UNIQUE,
        request_hash TEXT,
        retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
        created_at TEXT NOT NULL,
        started_at TEXT,
        ended_at TEXT,
        error_code TEXT,
        CHECK (
            (idempotency_key IS NULL AND request_hash IS NULL)
            OR
            (idempotency_key IS NOT NULL AND request_hash IS NOT NULL)
        )
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS run_attempts (
        attempt_id TEXT PRIMARY KEY,
        run_id TEXT NOT NULL,
        attempt_number INTEGER NOT NULL CHECK (attempt_number > 0),
        status TEXT NOT NULL CHECK (
            status IN ('running', 'succeeded', 'failed', 'interrupted', 'cancelled')
        ),
        worker_id TEXT NOT NULL,
        lease_expires_at TEXT,
        started_at TEXT NOT NULL,
        ended_at TEXT,
        error_code TEXT,
        UNIQUE (run_id, attempt_number),
        FOREIGN KEY (run_id)
            REFERENCES pipeline_runs (run_id) ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS run_datasets (
        run_dataset_id TEXT PRIMARY KEY,
        run_id TEXT NOT NULL,
        dataset_id TEXT NOT NULL,
        schema_version_id TEXT NOT NULL,
        status TEXT NOT NULL CHECK (
            status IN ('queued', 'running', 'succeeded', 'failed', 'blocked', 'cancelled')
        ),
        progress_records INTEGER NOT NULL DEFAULT 0 CHECK (progress_records >= 0),
        input_count INTEGER NOT NULL DEFAULT 0 CHECK (input_count >= 0),
        valid_count INTEGER NOT NULL DEFAULT 0 CHECK (valid_count >= 0),
        rejected_count INTEGER NOT NULL DEFAULT 0 CHECK (rejected_count >= 0),
        warning_count INTEGER NOT NULL DEFAULT 0 CHECK (warning_count >= 0),
        reconciled INTEGER NOT NULL DEFAULT 0 CHECK (reconciled IN (0, 1)),
        started_at TEXT,
        ended_at TEXT,
        error_code TEXT,
        UNIQUE (run_id, dataset_id),
        UNIQUE (run_dataset_id, dataset_id),
        UNIQUE (run_dataset_id, dataset_id, run_id),
        FOREIGN KEY (run_id)
            REFERENCES pipeline_runs (run_id) ON DELETE RESTRICT,
        FOREIGN KEY (dataset_id)
            REFERENCES datasets (dataset_id) ON DELETE RESTRICT,
        FOREIGN KEY (schema_version_id, dataset_id)
            REFERENCES dataset_schema_versions (schema_version_id, dataset_id)
            ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS source_files (
        source_file_id TEXT PRIMARY KEY,
        run_dataset_id TEXT NOT NULL,
        dataset_id TEXT NOT NULL,
        original_name TEXT NOT NULL,
        sha256 TEXT NOT NULL CHECK (length(sha256) = 64),
        byte_size INTEGER NOT NULL CHECK (byte_size >= 0),
        storage_key TEXT NOT NULL UNIQUE,
        metadata_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        UNIQUE (source_file_id, run_dataset_id, dataset_id),
        FOREIGN KEY (run_dataset_id, dataset_id)
            REFERENCES run_datasets (run_dataset_id, dataset_id)
            ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS run_records (
        run_record_id TEXT PRIMARY KEY,
        source_file_id TEXT NOT NULL,
        source_record_id TEXT NOT NULL,
        run_dataset_id TEXT NOT NULL,
        dataset_id TEXT NOT NULL,
        source_row_number INTEGER CHECK (
            source_row_number IS NULL OR source_row_number > 0
        ),
        raw_payload_json TEXT NOT NULL,
        transformed_payload_json TEXT,
        outcome TEXT NOT NULL DEFAULT 'staged' CHECK (
            outcome IN ('staged', 'clean', 'quarantined')
        ),
        validation_complete INTEGER NOT NULL DEFAULT 0 CHECK (
            validation_complete IN (0, 1)
        ),
        created_at TEXT NOT NULL,
        UNIQUE (source_file_id, source_record_id),
        UNIQUE (run_record_id, run_dataset_id, dataset_id),
        CHECK (
            (outcome = 'staged'
                AND transformed_payload_json IS NULL
                AND validation_complete = 0)
            OR
            (outcome = 'clean'
                AND transformed_payload_json IS NOT NULL
                AND validation_complete = 1)
            OR
            (outcome = 'quarantined'
                AND transformed_payload_json IS NULL
                AND validation_complete = 1)
        ),
        FOREIGN KEY (source_file_id, run_dataset_id, dataset_id)
            REFERENCES source_files (source_file_id, run_dataset_id, dataset_id)
            ON DELETE RESTRICT,
        FOREIGN KEY (run_dataset_id, dataset_id)
            REFERENCES run_datasets (run_dataset_id, dataset_id)
            ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS run_rule_results (
        run_rule_result_id TEXT PRIMARY KEY,
        run_dataset_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        dataset_id TEXT NOT NULL,
        rule_version_id TEXT NOT NULL,
        reference_dataset_id TEXT,
        reference_run_dataset_id TEXT,
        reference_run_id TEXT,
        reference_mode TEXT,
        evaluated_count INTEGER NOT NULL DEFAULT 0 CHECK (evaluated_count >= 0),
        passed_count INTEGER NOT NULL DEFAULT 0 CHECK (passed_count >= 0),
        failed_count INTEGER NOT NULL DEFAULT 0 CHECK (failed_count >= 0),
        warning_count INTEGER NOT NULL DEFAULT 0 CHECK (warning_count >= 0),
        UNIQUE (run_dataset_id, rule_version_id),
        UNIQUE (run_rule_result_id, run_dataset_id),
        CHECK (
            (
                reference_dataset_id IS NULL
                AND reference_run_dataset_id IS NULL
                AND reference_run_id IS NULL
                AND reference_mode IS NULL
            )
            OR
            (
                reference_dataset_id IS NOT NULL
                AND reference_run_dataset_id IS NOT NULL
                AND reference_run_id IS NOT NULL
                AND reference_mode IN ('same_run', 'published_snapshot')
            )
        ),
        CHECK (
            reference_mode IS NULL
            OR (reference_mode = 'same_run' AND reference_run_id = run_id)
            OR (
                reference_mode = 'published_snapshot'
                AND reference_run_id <> run_id
            )
        ),
        FOREIGN KEY (run_dataset_id, dataset_id, run_id)
            REFERENCES run_datasets (run_dataset_id, dataset_id, run_id)
            ON DELETE RESTRICT,
        FOREIGN KEY (rule_version_id, dataset_id)
            REFERENCES rule_versions (rule_version_id, dataset_id)
            ON DELETE RESTRICT,
        FOREIGN KEY (rule_version_id, dataset_id, reference_dataset_id)
            REFERENCES rule_versions (
                rule_version_id, dataset_id, reference_dataset_id
            )
            ON DELETE RESTRICT,
        FOREIGN KEY (
            reference_run_dataset_id, reference_dataset_id, reference_run_id
        )
            REFERENCES run_datasets (run_dataset_id, dataset_id, run_id)
            ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS record_violations (
        violation_id TEXT PRIMARY KEY,
        run_record_id TEXT NOT NULL,
        run_dataset_id TEXT NOT NULL,
        dataset_id TEXT NOT NULL,
        rule_version_id TEXT NOT NULL,
        violation_key TEXT NOT NULL,
        severity TEXT NOT NULL,
        blocks_record INTEGER NOT NULL CHECK (blocks_record IN (0, 1)),
        error_code TEXT NOT NULL,
        field_name TEXT,
        message TEXT NOT NULL,
        created_at TEXT NOT NULL,
        UNIQUE (run_record_id, violation_key),
        FOREIGN KEY (run_record_id, run_dataset_id, dataset_id)
            REFERENCES run_records (run_record_id, run_dataset_id, dataset_id)
            ON DELETE RESTRICT,
        FOREIGN KEY (run_dataset_id, rule_version_id)
            REFERENCES run_rule_results (run_dataset_id, rule_version_id)
            ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS run_metrics (
        metric_id TEXT PRIMARY KEY,
        run_dataset_id TEXT NOT NULL,
        dataset_id TEXT NOT NULL,
        metric_name TEXT NOT NULL,
        metric_value REAL NOT NULL,
        recorded_at TEXT NOT NULL,
        UNIQUE (run_dataset_id, metric_name),
        FOREIGN KEY (run_dataset_id, dataset_id)
            REFERENCES run_datasets (run_dataset_id, dataset_id)
            ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dataset_publications (
        dataset_id TEXT PRIMARY KEY,
        run_dataset_id TEXT NOT NULL,
        published_at TEXT NOT NULL,
        FOREIGN KEY (run_dataset_id, dataset_id)
            REFERENCES run_datasets (run_dataset_id, dataset_id)
            ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS publication_history (
        publication_id TEXT PRIMARY KEY,
        run_id TEXT NOT NULL,
        dataset_id TEXT NOT NULL,
        run_dataset_id TEXT NOT NULL,
        published_at TEXT NOT NULL,
        UNIQUE (run_dataset_id),
        FOREIGN KEY (run_dataset_id, dataset_id, run_id)
            REFERENCES run_datasets (run_dataset_id, dataset_id, run_id)
            ON DELETE RESTRICT
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_pipeline_runs_status_created
        ON pipeline_runs (status, created_at)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_run_attempts_status_lease
        ON run_attempts (status, lease_expires_at)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_run_datasets_dataset_status
        ON run_datasets (dataset_id, status)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_source_files_run_dataset
        ON source_files (run_dataset_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_run_records_dataset_outcome
        ON run_records (run_dataset_id, outcome)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_run_rule_results_rule
        ON run_rule_results (rule_version_id, run_dataset_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_record_violations_rule_severity
        ON record_violations (run_dataset_id, rule_version_id, severity)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_record_violations_record
        ON record_violations (run_record_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_run_metrics_dataset
        ON run_metrics (run_dataset_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_publication_history_dataset_time
        ON publication_history (dataset_id, published_at)
    """,
    """
    CREATE VIEW IF NOT EXISTS clean_records AS
        SELECT * FROM run_records WHERE outcome = 'clean'
    """,
    """
    CREATE VIEW IF NOT EXISTS quarantine_records AS
        SELECT * FROM run_records WHERE outcome = 'quarantined'
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_run_records_insert_staged
    BEFORE INSERT ON run_records
    WHEN NEW.outcome <> 'staged' OR NEW.validation_complete <> 0
    BEGIN
        SELECT RAISE(ABORT, 'records must be inserted in staged state');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_run_records_finalization_guard
    BEFORE UPDATE OF outcome ON run_records
    WHEN NEW.outcome <> OLD.outcome
    BEGIN
        SELECT CASE
            WHEN OLD.outcome <> 'staged'
            THEN RAISE(ABORT, 'finalized records are immutable')
        END;
        SELECT CASE
            WHEN NEW.outcome IN ('clean', 'quarantined')
                 AND NEW.validation_complete <> 1
            THEN RAISE(ABORT, 'record validation is not complete')
        END;
        SELECT CASE
            WHEN NEW.outcome = 'clean'
                 AND EXISTS (
                     SELECT 1
                     FROM record_violations
                     WHERE run_record_id = OLD.run_record_id
                       AND blocks_record = 1
                 )
            THEN RAISE(ABORT, 'blocking violations prevent clean finalization')
        END;
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_run_records_finalized_immutable
    BEFORE UPDATE ON run_records
    WHEN OLD.outcome IN ('clean', 'quarantined')
    BEGIN
        SELECT RAISE(ABORT, 'finalized records are immutable');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_run_records_finalized_delete
    BEFORE DELETE ON run_records
    WHEN OLD.outcome IN ('clean', 'quarantined')
    BEGIN
        SELECT RAISE(ABORT, 'finalized records cannot be deleted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_record_violations_insert_staged
    BEFORE INSERT ON record_violations
    WHEN COALESCE(
        (SELECT outcome FROM run_records WHERE run_record_id = NEW.run_record_id),
        ''
    ) <> 'staged'
    BEGIN
        SELECT RAISE(ABORT, 'violations can only be added to staged records');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_record_violations_finalized_update
    BEFORE UPDATE ON record_violations
    WHEN COALESCE(
             (SELECT outcome FROM run_records WHERE run_record_id = OLD.run_record_id),
             ''
         ) <> 'staged'
         OR COALESCE(
             (SELECT outcome FROM run_records WHERE run_record_id = NEW.run_record_id),
             ''
         ) <> 'staged'
    BEGIN
        SELECT RAISE(ABORT, 'violations for finalized records are immutable');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_record_violations_finalized_delete
    BEFORE DELETE ON record_violations
    WHEN COALESCE(
        (SELECT outcome FROM run_records WHERE run_record_id = OLD.run_record_id),
        ''
    ) <> 'staged'
    BEGIN
        SELECT RAISE(ABORT, 'violations for finalized records cannot be deleted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_pipeline_run_status_transition
    BEFORE UPDATE OF status ON pipeline_runs
    WHEN NEW.status <> OLD.status
         AND NOT (
             (OLD.status = 'queued'
                 AND NEW.status IN ('running', 'cancelled'))
             OR
             (OLD.status = 'running'
                 AND NEW.status IN ('succeeded', 'failed', 'queued', 'cancelled'))
             OR
             (OLD.status = 'failed' AND NEW.status = 'queued')
         )
    BEGIN
        SELECT RAISE(ABORT, 'invalid pipeline run status transition');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_pipeline_run_terminal_immutable
    BEFORE UPDATE ON pipeline_runs
    WHEN OLD.status IN ('succeeded', 'cancelled')
    BEGIN
        SELECT RAISE(ABORT, 'terminal pipeline runs are immutable');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_pipeline_run_insert_queued
    BEFORE INSERT ON pipeline_runs
    WHEN NEW.status <> 'queued'
    BEGIN
        SELECT RAISE(ABORT, 'pipeline runs must be inserted queued');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_pipeline_run_success_guard
    BEFORE UPDATE OF status ON pipeline_runs
    WHEN NEW.status = 'succeeded' AND OLD.status <> 'succeeded'
    BEGIN
        SELECT CASE
            WHEN NOT EXISTS (
                SELECT 1 FROM run_datasets WHERE run_id = NEW.run_id
            )
            THEN RAISE(ABORT, 'run has no participating datasets')
        END;
        SELECT CASE
            WHEN EXISTS (
                SELECT 1
                FROM run_datasets
                WHERE run_id = NEW.run_id
                  AND (
                      status <> 'succeeded'
                      OR reconciled <> 1
                      OR input_count <> valid_count + rejected_count
                  )
            )
            THEN RAISE(ABORT, 'all run datasets must succeed and reconcile')
        END;
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_pipeline_run_cancel_children
    AFTER UPDATE OF status ON pipeline_runs
    WHEN NEW.status = 'cancelled' AND OLD.status <> 'cancelled'
    BEGIN
        UPDATE run_attempts
        SET status = 'cancelled',
            ended_at = COALESCE(ended_at, NEW.ended_at, NEW.created_at),
            lease_expires_at = NULL
        WHERE run_id = NEW.run_id AND status = 'running';
        UPDATE run_datasets
        SET status = 'cancelled',
            ended_at = COALESCE(ended_at, NEW.ended_at, NEW.created_at)
        WHERE run_id = NEW.run_id AND status IN ('queued', 'running');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_run_attempt_insert_guard
    BEFORE INSERT ON run_attempts
    WHEN NEW.status <> 'running'
         OR COALESCE(
             (SELECT status FROM pipeline_runs WHERE run_id = NEW.run_id),
             ''
         ) <> 'running'
    BEGIN
        SELECT RAISE(ABORT, 'attempts require a running pipeline run');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_run_attempt_status_transition
    BEFORE UPDATE OF status ON run_attempts
    WHEN NEW.status <> OLD.status
         AND NOT (
             OLD.status = 'running'
             AND NEW.status IN ('succeeded', 'failed', 'interrupted', 'cancelled')
         )
    BEGIN
        SELECT RAISE(ABORT, 'invalid run attempt status transition');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_run_dataset_insert_queued
    BEFORE INSERT ON run_datasets
    WHEN NEW.status <> 'queued'
    BEGIN
        SELECT RAISE(ABORT, 'run datasets must be inserted queued');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_run_dataset_status_transition
    BEFORE UPDATE OF status ON run_datasets
    WHEN NEW.status <> OLD.status
         AND NOT (
             (OLD.status = 'queued'
                 AND NEW.status IN ('running', 'blocked', 'cancelled'))
             OR
             (OLD.status = 'running'
                 AND NEW.status IN ('succeeded', 'failed', 'queued', 'cancelled'))
             OR
             (OLD.status = 'failed' AND NEW.status = 'queued')
             OR
             (OLD.status = 'blocked' AND NEW.status = 'queued')
         )
    BEGIN
        SELECT RAISE(ABORT, 'invalid run dataset status transition');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_run_dataset_success_guard
    BEFORE UPDATE OF status ON run_datasets
    WHEN NEW.status = 'succeeded' AND OLD.status <> 'succeeded'
    BEGIN
        SELECT CASE
            WHEN NEW.reconciled <> 1
                 OR NEW.input_count <> NEW.valid_count + NEW.rejected_count
            THEN RAISE(ABORT, 'run dataset must reconcile before succeeding')
        END;
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_run_dataset_succeeded_immutable
    BEFORE UPDATE ON run_datasets
    WHEN OLD.status = 'succeeded'
    BEGIN
        SELECT RAISE(ABORT, 'successful run datasets are immutable');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_run_dataset_succeeded_no_delete
    BEFORE DELETE ON run_datasets
    WHEN OLD.status = 'succeeded'
    BEGIN
        SELECT RAISE(ABORT, 'successful run datasets cannot be deleted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_publication_history_insert_guard
    BEFORE INSERT ON publication_history
    BEGIN
        SELECT CASE
            WHEN dqm_publication_active() <> 1
            THEN RAISE(ABORT, 'publication must use the controlled publication operation')
        END;
        SELECT CASE
            WHEN COALESCE(
                (SELECT status FROM pipeline_runs WHERE run_id = NEW.run_id),
                ''
            ) <> 'succeeded'
            THEN RAISE(ABORT, 'publication requires a successful run')
        END;
        SELECT CASE
            WHEN NOT EXISTS (
                SELECT 1
                FROM run_datasets
                WHERE run_dataset_id = NEW.run_dataset_id
                  AND dataset_id = NEW.dataset_id
                  AND run_id = NEW.run_id
                  AND status = 'succeeded'
                  AND reconciled = 1
                  AND input_count = valid_count + rejected_count
            )
            THEN RAISE(ABORT, 'publication requires a successful reconciled dataset')
        END;
        SELECT CASE
            WHEN EXISTS (
                SELECT 1
                FROM run_datasets
                WHERE run_id = NEW.run_id
                  AND (
                      status <> 'succeeded'
                      OR reconciled <> 1
                      OR input_count <> valid_count + rejected_count
                  )
            )
            THEN RAISE(ABORT, 'all run datasets must succeed before publication')
        END;
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_publication_history_immutable_update
    BEFORE UPDATE ON publication_history
    BEGIN
        SELECT RAISE(ABORT, 'publication history is append-only');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_publication_history_immutable_delete
    BEFORE DELETE ON publication_history
    BEGIN
        SELECT RAISE(ABORT, 'publication history is append-only');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_dataset_publication_insert_guard
    BEFORE INSERT ON dataset_publications
    BEGIN
        SELECT CASE
            WHEN dqm_publication_active() <> 1
            THEN RAISE(ABORT, 'publication pointer requires the controlled publication operation')
        END;
        SELECT CASE
            WHEN NOT EXISTS (
                SELECT 1
                FROM publication_history
                WHERE run_dataset_id = NEW.run_dataset_id
                  AND dataset_id = NEW.dataset_id
                  AND published_at = NEW.published_at
            )
            THEN RAISE(ABORT, 'current publication requires a history event')
        END;
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_dataset_publication_update_guard
    BEFORE UPDATE ON dataset_publications
    BEGIN
        SELECT CASE
            WHEN dqm_publication_active() <> 1
            THEN RAISE(ABORT, 'publication pointer requires the controlled publication operation')
        END;
        SELECT CASE
            WHEN NOT EXISTS (
                SELECT 1
                FROM publication_history
                WHERE run_dataset_id = NEW.run_dataset_id
                  AND dataset_id = NEW.dataset_id
                  AND published_at = NEW.published_at
            )
            THEN RAISE(ABORT, 'current publication requires a history event')
        END;
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_dataset_publication_no_delete
    BEFORE DELETE ON dataset_publications
    BEGIN
        SELECT RAISE(ABORT, 'current publication pointer cannot be deleted');
    END
    """,
)


def initialize_database(database_path: str | Path) -> None:
    """Create the schema and apply versioned migrations without losing data."""
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            schema_version = connection.execute("PRAGMA user_version").fetchone()[0]
            if schema_version > SCHEMA_VERSION:
                raise RuntimeError(
                    f"Database schema version {schema_version} is newer than "
                    f"supported version {SCHEMA_VERSION}"
                )

            for statement in SCHEMA_STATEMENTS:
                connection.execute(statement)

            if schema_version < 2:
                _migrate_trigger_definitions_v2(connection)

            if schema_version < 3:
                _migrate_schema_v3(connection)

            if schema_version < 4:
                _migrate_schema_v4(connection)

            if schema_version < 5:
                _migrate_schema_v5(connection)

            if schema_version < 6:
                _migrate_schema_v6(connection)

            if schema_version < 7:
                _migrate_schema_v7(connection)

            if schema_version < 8:
                _migrate_schema_v8(connection)

            connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
    finally:
        connection.close()


def _migrate_trigger_definitions_v2(connection: sqlite3.Connection) -> None:
    """Replace record/publication triggers whose definitions changed in v2."""
    trigger_statements: dict[str, str] = {}
    for statement in SCHEMA_STATEMENTS:
        normalized_statement = statement.strip()
        for trigger_name in TRIGGERS_RECREATED_IN_V2:
            prefix = f"CREATE TRIGGER IF NOT EXISTS {trigger_name}"
            if normalized_statement.startswith(prefix):
                trigger_statements[trigger_name] = statement

    missing_triggers = set(TRIGGERS_RECREATED_IN_V2) - trigger_statements.keys()
    if missing_triggers:
        missing_names = ", ".join(sorted(missing_triggers))
        raise RuntimeError(f"Missing v2 trigger definitions: {missing_names}")

    for trigger_name in TRIGGERS_RECREATED_IN_V2:
        connection.execute(f'DROP TRIGGER IF EXISTS "{trigger_name}"')
        connection.execute(trigger_statements[trigger_name])


def _migrate_schema_v3(connection: sqlite3.Connection) -> None:
    """Add Phase 4A metadata, active pointers, and immutable run selections."""
    connection.execute(
        "ALTER TABLE datasets ADD COLUMN description TEXT NOT NULL DEFAULT ''"
    )
    connection.execute(
        "ALTER TABLE validation_rules ADD COLUMN description TEXT NOT NULL DEFAULT ''"
    )
    connection.execute("ALTER TABLE validation_rules ADD COLUMN system_key TEXT")

    connection.execute(
        """
        CREATE UNIQUE INDEX uq_validation_rules_dataset_system_key
        ON validation_rules (dataset_id, system_key)
        WHERE system_key IS NOT NULL
        """
    )
    connection.execute(
        """
        CREATE UNIQUE INDEX uq_rule_versions_version_rule_dataset
        ON rule_versions (rule_version_id, rule_id, dataset_id)
        """
    )
    connection.execute(
        """
        CREATE TABLE dataset_active_schema_versions (
            dataset_id TEXT PRIMARY KEY,
            schema_version_id TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (dataset_id)
                REFERENCES datasets (dataset_id) ON DELETE RESTRICT,
            FOREIGN KEY (schema_version_id, dataset_id)
                REFERENCES dataset_schema_versions (schema_version_id, dataset_id)
                ON DELETE RESTRICT
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE validation_rule_active_versions (
            rule_id TEXT PRIMARY KEY,
            dataset_id TEXT NOT NULL,
            rule_version_id TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (rule_id, dataset_id)
                REFERENCES validation_rules (rule_id, dataset_id)
                ON DELETE RESTRICT,
            FOREIGN KEY (rule_version_id, rule_id, dataset_id)
                REFERENCES rule_versions (rule_version_id, rule_id, dataset_id)
                ON DELETE RESTRICT
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE run_rule_selections (
            run_rule_selection_id TEXT PRIMARY KEY,
            run_dataset_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            dataset_id TEXT NOT NULL,
            rule_version_id TEXT NOT NULL,
            selected_at TEXT NOT NULL,
            UNIQUE (run_dataset_id, rule_version_id),
            FOREIGN KEY (run_dataset_id, dataset_id, run_id)
                REFERENCES run_datasets (run_dataset_id, dataset_id, run_id)
                ON DELETE RESTRICT,
            FOREIGN KEY (rule_version_id, dataset_id)
                REFERENCES rule_versions (rule_version_id, dataset_id)
                ON DELETE RESTRICT
        )
        """
    )

    trigger_statements = (
        """
        CREATE TRIGGER trg_dataset_schema_versions_immutable_update
        BEFORE UPDATE ON dataset_schema_versions
        BEGIN
            SELECT RAISE(ABORT, 'dataset schema versions are immutable');
        END
        """,
        """
        CREATE TRIGGER trg_dataset_schema_versions_immutable_delete
        BEFORE DELETE ON dataset_schema_versions
        BEGIN
            SELECT RAISE(ABORT, 'dataset schema versions are immutable');
        END
        """,
        """
        CREATE TRIGGER trg_rule_versions_immutable_update
        BEFORE UPDATE ON rule_versions
        BEGIN
            SELECT RAISE(ABORT, 'rule versions are immutable');
        END
        """,
        """
        CREATE TRIGGER trg_rule_versions_immutable_delete
        BEFORE DELETE ON rule_versions
        BEGIN
            SELECT RAISE(ABORT, 'rule versions are immutable');
        END
        """,
        """
        CREATE TRIGGER trg_run_rule_selections_immutable_update
        BEFORE UPDATE ON run_rule_selections
        BEGIN
            SELECT RAISE(ABORT, 'run rule selections are immutable');
        END
        """,
        """
        CREATE TRIGGER trg_run_rule_selections_immutable_delete
        BEFORE DELETE ON run_rule_selections
        BEGIN
            SELECT RAISE(ABORT, 'run rule selections are immutable');
        END
        """,
        """
        CREATE TRIGGER trg_run_rule_results_selected_insert
        BEFORE INSERT ON run_rule_results
        WHEN NOT EXISTS (
            SELECT 1
            FROM run_rule_selections
            WHERE run_dataset_id = NEW.run_dataset_id
              AND dataset_id = NEW.dataset_id
              AND rule_version_id = NEW.rule_version_id
        )
        BEGIN
            SELECT RAISE(ABORT, 'rule version was not selected for this run dataset');
        END
        """,
        """
        CREATE TRIGGER trg_run_rule_results_selected_update
        BEFORE UPDATE OF run_dataset_id, dataset_id, rule_version_id
        ON run_rule_results
        WHEN NOT EXISTS (
            SELECT 1
            FROM run_rule_selections
            WHERE run_dataset_id = NEW.run_dataset_id
              AND dataset_id = NEW.dataset_id
              AND rule_version_id = NEW.rule_version_id
        )
        BEGIN
            SELECT RAISE(ABORT, 'rule version was not selected for this run dataset');
        END
        """,
        """
        CREATE TRIGGER trg_run_datasets_started_at_insert
        BEFORE INSERT ON run_datasets
        WHEN NEW.started_at IS NOT NULL
        BEGIN
            SELECT RAISE(ABORT, 'run dataset start time is set on running transition');
        END
        """,
        """
        CREATE TRIGGER trg_run_datasets_started_at_required
        BEFORE UPDATE OF status ON run_datasets
        WHEN NEW.status = 'running'
             AND OLD.status <> 'running'
             AND NEW.started_at IS NULL
        BEGIN
            SELECT RAISE(ABORT, 'run dataset start time is required when running');
        END
        """,
        """
        CREATE TRIGGER trg_run_datasets_started_at_immutable
        BEFORE UPDATE OF started_at ON run_datasets
        WHEN NEW.started_at IS NOT OLD.started_at
             AND NOT (
                 OLD.status = 'queued'
                 AND NEW.status = 'running'
                 AND OLD.started_at IS NULL
                 AND NEW.started_at IS NOT NULL
             )
        BEGIN
            SELECT RAISE(ABORT, 'run dataset start time is immutable');
        END
        """,
    )
    for statement in trigger_statements:
        connection.execute(statement)


def _migrate_schema_v4(connection: sqlite3.Connection) -> None:
    """Require run-rule selections to be made from active rules while queued."""
    connection.execute(
        """
        CREATE TRIGGER trg_run_rule_selections_insert_guard
        BEFORE INSERT ON run_rule_selections
        WHEN NOT EXISTS (
            SELECT 1
            FROM run_datasets AS rd
            JOIN pipeline_runs AS pr
              ON pr.run_id = rd.run_id
            JOIN rule_versions AS rv
              ON rv.rule_version_id = NEW.rule_version_id
             AND rv.dataset_id = NEW.dataset_id
            JOIN validation_rule_active_versions AS active
              ON active.rule_id = rv.rule_id
             AND active.dataset_id = rv.dataset_id
             AND active.rule_version_id = rv.rule_version_id
            WHERE rd.run_dataset_id = NEW.run_dataset_id
              AND rd.run_id = NEW.run_id
              AND rd.dataset_id = NEW.dataset_id
              AND rd.status = 'queued'
              AND pr.status = 'queued'
              AND rv.enabled = 1
        )
        BEGIN
            SELECT RAISE(
                ABORT,
                'rule selection requires queued run and dataset with active enabled rule version'
            );
        END
        """
    )


def _migrate_schema_v5(connection: sqlite3.Connection) -> None:
    """Prevent selecting multiple versions of one rule in a run-dataset."""
    connection.execute('DROP TRIGGER IF EXISTS "trg_run_rule_selections_insert_guard"')
    connection.execute(
        """
        CREATE TRIGGER trg_run_rule_selections_insert_guard
        BEFORE INSERT ON run_rule_selections
        WHEN NOT EXISTS (
            SELECT 1
            FROM run_datasets AS rd
            JOIN pipeline_runs AS pr
              ON pr.run_id = rd.run_id
            JOIN rule_versions AS rv
              ON rv.rule_version_id = NEW.rule_version_id
             AND rv.dataset_id = NEW.dataset_id
            JOIN validation_rule_active_versions AS active
              ON active.rule_id = rv.rule_id
             AND active.dataset_id = rv.dataset_id
             AND active.rule_version_id = rv.rule_version_id
            WHERE rd.run_dataset_id = NEW.run_dataset_id
              AND rd.run_id = NEW.run_id
              AND rd.dataset_id = NEW.dataset_id
              AND rd.status = 'queued'
              AND pr.status = 'queued'
              AND rv.enabled = 1
        )
        OR EXISTS (
            SELECT 1
            FROM run_rule_selections AS existing
            JOIN rule_versions AS selected_rule
              ON selected_rule.rule_version_id = existing.rule_version_id
             AND selected_rule.dataset_id = existing.dataset_id
            JOIN rule_versions AS candidate_rule
              ON candidate_rule.rule_version_id = NEW.rule_version_id
             AND candidate_rule.dataset_id = NEW.dataset_id
            WHERE existing.run_dataset_id = NEW.run_dataset_id
              AND selected_rule.rule_id = candidate_rule.rule_id
        )
        BEGIN
            SELECT RAISE(
                ABORT,
                'rule selection requires queued run and dataset with active enabled rule version and one version per logical rule'
            );
        END
        """
    )


def _migrate_schema_v6(connection: sqlite3.Connection) -> None:
    """Persist whether a rule version blocks record acceptance."""
    connection.execute(
        """
        ALTER TABLE rule_versions
        ADD COLUMN blocks_record INTEGER NOT NULL DEFAULT 0
        CHECK (blocks_record IN (0, 1))
        """
    )


def _migrate_schema_v7(connection: sqlite3.Connection) -> None:
    """Persist transformation failures, quarantine payloads, and reconciliation."""
    connection.execute(
        """
        CREATE TABLE record_processing_errors (
            processing_error_id TEXT PRIMARY KEY,
            run_record_id TEXT NOT NULL,
            field_name TEXT,
            error_code TEXT NOT NULL,
            message TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY (run_record_id)
                REFERENCES run_records (run_record_id) ON DELETE RESTRICT
        )
        """
    )
    connection.execute(
        """
        CREATE INDEX idx_record_processing_errors_record
        ON record_processing_errors (run_record_id)
        """
    )
    connection.execute(
        """
        CREATE TABLE quarantine_record_payloads (
            run_record_id TEXT PRIMARY KEY,
            transformed_payload_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY (run_record_id)
                REFERENCES run_records (run_record_id) ON DELETE RESTRICT
        )
        """
    )
    connection.execute(
        """
        CREATE TRIGGER quarantine_record_payloads_immutable_update
        BEFORE UPDATE ON quarantine_record_payloads
        BEGIN
            SELECT RAISE(ABORT, 'quarantine payloads are immutable');
        END
        """
    )
    connection.execute(
        """
        CREATE TRIGGER quarantine_record_payloads_immutable_delete
        BEFORE DELETE ON quarantine_record_payloads
        BEGIN
            SELECT RAISE(ABORT, 'quarantine payloads cannot be deleted');
        END
        """
    )
    connection.execute(
        """
        CREATE TRIGGER quarantine_record_payloads_insert_staged
        BEFORE INSERT ON quarantine_record_payloads
        WHEN COALESCE(
            (SELECT outcome FROM run_records
             WHERE run_record_id = NEW.run_record_id),
            ''
        ) <> 'staged'
        BEGIN
            SELECT RAISE(ABORT, 'quarantine payloads require a staged record');
        END
        """
    )
    connection.execute(
        """
        CREATE TRIGGER record_processing_errors_insert_staged
        BEFORE INSERT ON record_processing_errors
        WHEN COALESCE(
            (SELECT outcome FROM run_records
             WHERE run_record_id = NEW.run_record_id),
            ''
        ) <> 'staged'
        BEGIN
            SELECT RAISE(ABORT, 'processing errors require a staged record');
        END
        """
    )
    connection.execute(
        """
        CREATE TRIGGER record_processing_errors_finalized_update
        BEFORE UPDATE ON record_processing_errors
        WHEN COALESCE(
            (SELECT outcome FROM run_records
             WHERE run_record_id = OLD.run_record_id),
            ''
        ) <> 'staged'
        BEGIN
            SELECT RAISE(ABORT, 'processing errors are immutable after finalization');
        END
        """
    )
    connection.execute(
        """
        CREATE TRIGGER record_processing_errors_finalized_delete
        BEFORE DELETE ON record_processing_errors
        WHEN COALESCE(
            (SELECT outcome FROM run_records
             WHERE run_record_id = OLD.run_record_id),
            ''
        ) <> 'staged'
        BEGIN
            SELECT RAISE(ABORT, 'processing errors cannot be deleted after finalization');
        END
        """
    )
    connection.execute(
        """
        CREATE TABLE run_dataset_reconciliations (
            run_dataset_id TEXT PRIMARY KEY,
            dataset_id TEXT NOT NULL,
            input_records INTEGER NOT NULL CHECK (input_records >= 0),
            clean_records INTEGER NOT NULL CHECK (clean_records >= 0),
            quarantined_records INTEGER NOT NULL CHECK (quarantined_records >= 0),
            explicitly_accounted_records INTEGER NOT NULL
                CHECK (explicitly_accounted_records >= 0),
            exclusions_json TEXT NOT NULL,
            reconciled_at TEXT NOT NULL,
            CHECK (
                input_records = clean_records + quarantined_records
                    + explicitly_accounted_records
            ),
            FOREIGN KEY (run_dataset_id, dataset_id)
                REFERENCES run_datasets (run_dataset_id, dataset_id)
                ON DELETE RESTRICT
        )
        """
    )
    connection.execute(
        """
        CREATE TRIGGER run_dataset_reconciliations_immutable_update
        BEFORE UPDATE ON run_dataset_reconciliations
        BEGIN
            SELECT RAISE(ABORT, 'run-dataset reconciliation is immutable');
        END
        """
    )
    connection.execute(
        """
        CREATE TRIGGER run_dataset_reconciliations_immutable_delete
        BEFORE DELETE ON run_dataset_reconciliations
        BEGIN
            SELECT RAISE(ABORT, 'run-dataset reconciliation cannot be deleted');
        END
        """
    )
    connection.execute('DROP TRIGGER IF EXISTS "trg_run_dataset_success_guard"')
    connection.execute(
        """
        CREATE TRIGGER trg_run_dataset_success_guard
        BEFORE UPDATE OF status ON run_datasets
        WHEN NEW.status = 'succeeded' AND OLD.status <> 'succeeded'
        BEGIN
            SELECT CASE
                WHEN NEW.reconciled <> 1
                     OR NEW.input_count <> NEW.valid_count + NEW.rejected_count
                         + COALESCE((
                             SELECT explicitly_accounted_records
                             FROM run_dataset_reconciliations
                             WHERE run_dataset_id = NEW.run_dataset_id
                               AND dataset_id = NEW.dataset_id
                         ), 0)
                     OR EXISTS (
                         SELECT 1
                         FROM run_dataset_reconciliations
                         WHERE run_dataset_id = NEW.run_dataset_id
                           AND dataset_id = NEW.dataset_id
                           AND (
                               input_records <> NEW.input_count
                               OR clean_records <> NEW.valid_count
                               OR quarantined_records <> NEW.rejected_count
                           )
                     )
                THEN RAISE(ABORT, 'run dataset must reconcile before succeeding')
            END;
        END
        """
    )
    connection.execute('DROP TRIGGER IF EXISTS "trg_pipeline_run_success_guard"')
    connection.execute(
        """
        CREATE TRIGGER trg_pipeline_run_success_guard
        BEFORE UPDATE OF status ON pipeline_runs
        WHEN NEW.status = 'succeeded' AND OLD.status <> 'succeeded'
        BEGIN
            SELECT CASE
                WHEN NOT EXISTS (
                    SELECT 1 FROM run_datasets WHERE run_id = NEW.run_id
                )
                THEN RAISE(ABORT, 'run has no participating datasets')
            END;
            SELECT CASE
                WHEN EXISTS (
                    SELECT 1
                    FROM run_datasets AS run_dataset
                    LEFT JOIN run_dataset_reconciliations AS reconciliation
                      ON reconciliation.run_dataset_id = run_dataset.run_dataset_id
                     AND reconciliation.dataset_id = run_dataset.dataset_id
                    WHERE run_dataset.run_id = NEW.run_id
                      AND (
                          run_dataset.status <> 'succeeded'
                          OR run_dataset.reconciled <> 1
                          OR run_dataset.input_count <> run_dataset.valid_count
                              + run_dataset.rejected_count
                              + COALESCE(
                                  reconciliation.explicitly_accounted_records, 0
                              )
                          OR (
                              reconciliation.run_dataset_id IS NOT NULL
                              AND (
                                  reconciliation.input_records
                                      <> run_dataset.input_count
                                  OR reconciliation.clean_records
                                      <> run_dataset.valid_count
                                  OR reconciliation.quarantined_records
                                      <> run_dataset.rejected_count
                              )
                          )
                      )
                )
                THEN RAISE(ABORT, 'all run datasets must succeed and reconcile')
            END;
        END
        """
    )
    connection.execute('DROP TRIGGER IF EXISTS "trg_publication_history_insert_guard"')
    connection.execute(
        """
        CREATE TRIGGER trg_publication_history_insert_guard
        BEFORE INSERT ON publication_history
        BEGIN
            SELECT CASE
                WHEN dqm_publication_active() <> 1
                THEN RAISE(ABORT, 'publication must use the controlled publication operation')
            END;
            SELECT CASE
                WHEN COALESCE(
                    (SELECT status FROM pipeline_runs WHERE run_id = NEW.run_id),
                    ''
                ) <> 'succeeded'
                THEN RAISE(ABORT, 'publication requires a successful run')
            END;
            SELECT CASE
                WHEN NOT EXISTS (
                    SELECT 1
                    FROM run_datasets AS run_dataset
                    LEFT JOIN run_dataset_reconciliations AS reconciliation
                      ON reconciliation.run_dataset_id = run_dataset.run_dataset_id
                     AND reconciliation.dataset_id = run_dataset.dataset_id
                    WHERE run_dataset.run_dataset_id = NEW.run_dataset_id
                      AND run_dataset.dataset_id = NEW.dataset_id
                      AND run_dataset.run_id = NEW.run_id
                      AND run_dataset.status = 'succeeded'
                      AND run_dataset.reconciled = 1
                      AND run_dataset.input_count = run_dataset.valid_count
                          + run_dataset.rejected_count
                          + COALESCE(
                              reconciliation.explicitly_accounted_records, 0
                          )
                      AND (
                          reconciliation.run_dataset_id IS NULL
                          OR (
                              reconciliation.input_records = run_dataset.input_count
                              AND reconciliation.clean_records = run_dataset.valid_count
                              AND reconciliation.quarantined_records
                                  = run_dataset.rejected_count
                          )
                      )
                )
                THEN RAISE(ABORT, 'publication requires a successful reconciled dataset')
            END;
            SELECT CASE
                WHEN EXISTS (
                    SELECT 1
                    FROM run_datasets AS run_dataset
                    LEFT JOIN run_dataset_reconciliations AS reconciliation
                      ON reconciliation.run_dataset_id = run_dataset.run_dataset_id
                     AND reconciliation.dataset_id = run_dataset.dataset_id
                    WHERE run_dataset.run_id = NEW.run_id
                      AND (
                          run_dataset.status <> 'succeeded'
                          OR run_dataset.reconciled <> 1
                          OR run_dataset.input_count <> run_dataset.valid_count
                              + run_dataset.rejected_count
                              + COALESCE(
                                  reconciliation.explicitly_accounted_records, 0
                              )
                          OR (
                              reconciliation.run_dataset_id IS NOT NULL
                              AND (
                                  reconciliation.input_records
                                      <> run_dataset.input_count
                                  OR reconciliation.clean_records
                                      <> run_dataset.valid_count
                                  OR reconciliation.quarantined_records
                                      <> run_dataset.rejected_count
                              )
                          )
                      )
                )
                THEN RAISE(ABORT, 'all run datasets must succeed before publication')
            END;
        END
        """
    )


def _migrate_schema_v8(connection: sqlite3.Connection) -> None:
    """Persist execution duration for immutable per-rule run results."""
    connection.execute(
        """
        ALTER TABLE run_rule_results
        ADD COLUMN duration_ms REAL NOT NULL DEFAULT 0
        CHECK (duration_ms >= 0)
        """
    )


def initialize_default_database() -> None:
    """Initialize the configured default database under the project data folder."""
    from app.core.settings import get_settings

    initialize_database(get_settings().database_path)
