"""Database operations for datasets and immutable dataset schema versions."""

import json
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path

from app.database.connection import connect_database, transaction
from app.schemas.datasets import (
    ActiveSchemaVersionInfo,
    DatasetCreate,
    DatasetDescriptionUpdate,
    DatasetResponse,
    DatasetSchemaDocument,
    SchemaVersionResponse,
)


class DatasetNotFoundError(LookupError):
    """Raised when a requested dataset does not exist."""


class SchemaVersionNotFoundError(LookupError):
    """Raised when a requested schema version does not exist."""


class DatasetNameConflictError(Exception):
    """Raised when a dataset name is already in use."""


class SchemaActivationConflictError(Exception):
    """Raised when a schema cannot be activated without violating database rules."""


class SystemRuleActivationConflictError(SchemaActivationConflictError):
    """Raised when schema key synchronization conflicts with a user uniqueness rule."""


def create_dataset(database_path: str | Path, request: DatasetCreate) -> DatasetResponse:
    """Create one dataset with a UUID and UTC creation timestamp."""
    dataset_id = str(uuid.uuid4())
    created_at = _utc_timestamp()
    connection = connect_database(database_path)
    try:
        try:
            with transaction(connection):
                connection.execute(
                    """
                    INSERT INTO datasets (dataset_id, dataset_name, description, created_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (dataset_id, request.name, request.description or "", created_at),
                )
        except sqlite3.IntegrityError as exc:
            if "dataset_name" in str(exc):
                raise DatasetNameConflictError from exc
            raise
    finally:
        connection.close()

    return DatasetResponse(
        dataset_id=dataset_id,
        name=request.name,
        description=request.description or None,
        created_at=created_at,
        active_schema_version=None,
    )


def list_datasets(database_path: str | Path) -> list[DatasetResponse]:
    """Return all datasets, including explicitly active schema summaries."""
    connection = connect_database(database_path)
    try:
        rows = connection.execute(
            """
            SELECT d.dataset_id, d.dataset_name, d.description, d.created_at,
                   active.schema_version_id, schema.version AS active_version
            FROM datasets AS d
            LEFT JOIN dataset_active_schema_versions AS active
              ON active.dataset_id = d.dataset_id
            LEFT JOIN dataset_schema_versions AS schema
              ON schema.schema_version_id = active.schema_version_id
             AND schema.dataset_id = active.dataset_id
            ORDER BY d.created_at, d.dataset_name, d.dataset_id
            """
        ).fetchall()
        return [_dataset_response(row) for row in rows]
    finally:
        connection.close()


def get_dataset(database_path: str | Path, dataset_id: str) -> DatasetResponse:
    """Return one dataset and its active schema summary, if any."""
    connection = connect_database(database_path)
    try:
        row = connection.execute(
            """
            SELECT d.dataset_id, d.dataset_name, d.description, d.created_at,
                   active.schema_version_id, schema.version AS active_version
            FROM datasets AS d
            LEFT JOIN dataset_active_schema_versions AS active
              ON active.dataset_id = d.dataset_id
            LEFT JOIN dataset_schema_versions AS schema
              ON schema.schema_version_id = active.schema_version_id
             AND schema.dataset_id = active.dataset_id
            WHERE d.dataset_id = ?
            """,
            (dataset_id,),
        ).fetchone()
        if row is None:
            raise DatasetNotFoundError(dataset_id)
        return _dataset_response(row)
    finally:
        connection.close()


def update_dataset_description(
    database_path: str | Path,
    dataset_id: str,
    request: DatasetDescriptionUpdate,
) -> DatasetResponse:
    """Replace only the description of an existing dataset."""
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            cursor = connection.execute(
                "UPDATE datasets SET description = ? WHERE dataset_id = ?",
                (request.description or "", dataset_id),
            )
            if cursor.rowcount == 0:
                raise DatasetNotFoundError(dataset_id)
    finally:
        connection.close()
    return get_dataset(database_path, dataset_id)


def create_schema_version(
    database_path: str | Path,
    dataset_id: str,
    schema_document: DatasetSchemaDocument,
) -> SchemaVersionResponse:
    """Create and activate a new immutable schema in one transaction."""
    schema_version_id = str(uuid.uuid4())
    created_at = _utc_timestamp()
    schema_json = json.dumps(
        schema_document.model_dump(mode="json", exclude_unset=True),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            if not _dataset_exists(connection, dataset_id):
                raise DatasetNotFoundError(dataset_id)
            version = connection.execute(
                """
                SELECT COALESCE(MAX(version), 0) + 1
                FROM dataset_schema_versions
                WHERE dataset_id = ?
                """,
                (dataset_id,),
            ).fetchone()[0]
            connection.execute(
                """
                INSERT INTO dataset_schema_versions
                    (schema_version_id, dataset_id, version, schema_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (schema_version_id, dataset_id, version, schema_json, created_at),
            )
            try:
                _sync_system_rules(connection, dataset_id, schema_document, created_at)
                _set_active_schema(connection, dataset_id, schema_version_id, created_at)
            except SystemRuleActivationConflictError:
                raise
            except sqlite3.IntegrityError as exc:
                raise SchemaActivationConflictError from exc
    finally:
        connection.close()

    return SchemaVersionResponse(
        schema_version_id=schema_version_id,
        dataset_id=dataset_id,
        version=version,
        schema=schema_document,
        created_at=created_at,
        active=True,
    )


def list_schema_versions(
    database_path: str | Path, dataset_id: str
) -> list[SchemaVersionResponse]:
    """List a dataset's immutable schema versions in ascending version order."""
    connection = connect_database(database_path)
    try:
        if not _dataset_exists(connection, dataset_id):
            raise DatasetNotFoundError(dataset_id)
        rows = connection.execute(
            """
            SELECT schema.schema_version_id, schema.dataset_id, schema.version,
                   schema.schema_json, schema.created_at,
                   CASE WHEN active.schema_version_id IS NULL THEN 0 ELSE 1 END AS active
            FROM dataset_schema_versions AS schema
            LEFT JOIN dataset_active_schema_versions AS active
              ON active.dataset_id = schema.dataset_id
             AND active.schema_version_id = schema.schema_version_id
            WHERE schema.dataset_id = ?
            ORDER BY schema.version
            """,
            (dataset_id,),
        ).fetchall()
        return [_schema_response(row) for row in rows]
    finally:
        connection.close()


def get_schema_version(
    database_path: str | Path, dataset_id: str, version: int
) -> SchemaVersionResponse:
    """Get an immutable schema version by dataset and version number."""
    connection = connect_database(database_path)
    try:
        if not _dataset_exists(connection, dataset_id):
            raise DatasetNotFoundError(dataset_id)
        row = connection.execute(
            """
            SELECT schema.schema_version_id, schema.dataset_id, schema.version,
                   schema.schema_json, schema.created_at,
                   CASE WHEN active.schema_version_id IS NULL THEN 0 ELSE 1 END AS active
            FROM dataset_schema_versions AS schema
            LEFT JOIN dataset_active_schema_versions AS active
              ON active.dataset_id = schema.dataset_id
             AND active.schema_version_id = schema.schema_version_id
            WHERE schema.dataset_id = ? AND schema.version = ?
            """,
            (dataset_id, version),
        ).fetchone()
        if row is None:
            raise SchemaVersionNotFoundError(version)
        return _schema_response(row)
    finally:
        connection.close()


def activate_schema_version(
    database_path: str | Path, dataset_id: str, version: int
) -> SchemaVersionResponse:
    """Atomically point the dataset at an existing immutable schema version."""
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            if not _dataset_exists(connection, dataset_id):
                raise DatasetNotFoundError(dataset_id)
            row = connection.execute(
                """
                SELECT schema_version_id, schema_json, created_at
                FROM dataset_schema_versions
                WHERE dataset_id = ? AND version = ?
                """,
                (dataset_id, version),
            ).fetchone()
            if row is None:
                raise SchemaVersionNotFoundError(version)
            try:
                schema_document = DatasetSchemaDocument.model_validate_json(
                    row["schema_json"]
                )
                _sync_system_rules(
                    connection, dataset_id, schema_document, _utc_timestamp()
                )
                _set_active_schema(
                    connection, dataset_id, row["schema_version_id"], _utc_timestamp()
                )
            except SystemRuleActivationConflictError:
                raise
            except sqlite3.IntegrityError as exc:
                raise SchemaActivationConflictError from exc
            active_version_id = row["schema_version_id"]
            schema_json = row["schema_json"]
            created_at = row["created_at"]
    finally:
        connection.close()

    return SchemaVersionResponse(
        schema_version_id=active_version_id,
        dataset_id=dataset_id,
        version=version,
        schema=DatasetSchemaDocument.model_validate_json(schema_json),
        created_at=created_at,
        active=True,
    )


def _set_active_schema(
    connection: sqlite3.Connection,
    dataset_id: str,
    schema_version_id: str,
    updated_at: str,
) -> None:
    connection.execute(
        """
        INSERT INTO dataset_active_schema_versions
            (dataset_id, schema_version_id, updated_at)
        VALUES (?, ?, ?)
        ON CONFLICT(dataset_id) DO UPDATE SET
            schema_version_id = excluded.schema_version_id,
            updated_at = excluded.updated_at
        """,
        (dataset_id, schema_version_id, updated_at),
    )


def _sync_system_rules(
    connection: sqlite3.Connection,
    dataset_id: str,
    schema_document: DatasetSchemaDocument,
    timestamp: str,
) -> None:
    from app.services.rules import SystemRuleConflictError, sync_system_uniqueness_rules

    try:
        sync_system_uniqueness_rules(
            connection, dataset_id, schema_document, timestamp
        )
    except SystemRuleConflictError as exc:
        raise SystemRuleActivationConflictError from exc


def _dataset_exists(connection: sqlite3.Connection, dataset_id: str) -> bool:
    return (
        connection.execute(
            "SELECT 1 FROM datasets WHERE dataset_id = ?", (dataset_id,)
        ).fetchone()
        is not None
    )


def _dataset_response(row: sqlite3.Row) -> DatasetResponse:
    active_schema = None
    if row["schema_version_id"] is not None:
        active_schema = ActiveSchemaVersionInfo(
            schema_version_id=row["schema_version_id"],
            version=row["active_version"],
        )
    return DatasetResponse(
        dataset_id=row["dataset_id"],
        name=row["dataset_name"],
        description=row["description"] or None,
        created_at=row["created_at"],
        active_schema_version=active_schema,
    )


def _schema_response(row: sqlite3.Row) -> SchemaVersionResponse:
    return SchemaVersionResponse(
        schema_version_id=row["schema_version_id"],
        dataset_id=row["dataset_id"],
        version=row["version"],
        schema=json.loads(row["schema_json"]),
        created_at=row["created_at"],
        active=bool(row["active"]),
    )


def _utc_timestamp() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )
