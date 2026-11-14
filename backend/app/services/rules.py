"""Database operations for user rules and system-managed key rules."""

import json
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.database.connection import connect_database, transaction
from app.schemas.datasets import DatasetSchemaDocument, normalize_column_name
from app.schemas.rules import (
    ActiveRuleVersionInfo,
    RuleDescriptionUpdate,
    RuleIdentityCreate,
    RuleResponse,
    RuleType,
    RuleVersionCreate,
    RuleVersionResponse,
    UniquenessRuleProof,
    canonical_business_key_fingerprint,
    canonical_uniqueness_identity,
    validate_rule_configuration,
)


class RuleNotFoundError(LookupError):
    """Raised when a requested rule does not exist."""


class RuleVersionNotFoundError(LookupError):
    """Raised when a requested rule version does not exist."""


class DatasetNotFoundError(LookupError):
    """Raised when a rule's dataset or referenced dataset does not exist."""


class ActiveSchemaRequiredError(Exception):
    """Raised when a rule version requires an active schema that is missing."""


class RuleNameConflictError(Exception):
    """Raised when a rule name is already in use for a dataset."""


class RuleVersionConflictError(Exception):
    """Raised when a rule version conflicts with an active system uniqueness rule."""


class SystemRuleConflictError(Exception):
    """Raised when system uniqueness synchronization conflicts with a user rule."""


class SystemManagedRuleError(Exception):
    """Raised when a user endpoint attempts to modify a system-managed rule."""


class RuleConfigurationError(ValueError):
    """Raised when configuration is invalid against active schema documents."""


def create_rule(
    database_path: str | Path,
    dataset_id: str,
    request: RuleIdentityCreate,
) -> RuleResponse:
    """Create one user-managed rule identity."""
    rule_id = str(uuid.uuid4())
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            _require_dataset(connection, dataset_id)
            try:
                connection.execute(
                    """
                    INSERT INTO validation_rules
                        (rule_id, dataset_id, rule_name, rule_type, description, system_key)
                    VALUES (?, ?, ?, ?, ?, NULL)
                    """,
                    (
                        rule_id,
                        dataset_id,
                        request.name,
                        request.rule_type,
                        request.description or "",
                    ),
                )
            except sqlite3.IntegrityError as exc:
                if "validation_rules.dataset_id, validation_rules.rule_name" in str(exc):
                    raise RuleNameConflictError from exc
                raise
            return _get_rule(connection, rule_id)
    finally:
        connection.close()


def list_rules(database_path: str | Path, dataset_id: str) -> list[RuleResponse]:
    """List dataset rules with their active-version summaries."""
    connection = connect_database(database_path)
    try:
        _require_dataset(connection, dataset_id)
        rows = connection.execute(
            """
            SELECT rule.rule_id
            FROM validation_rules AS rule
            WHERE rule.dataset_id = ?
            ORDER BY rule.rule_name, rule.rule_id
            """,
            (dataset_id,),
        ).fetchall()
        return [_get_rule(connection, row["rule_id"]) for row in rows]
    finally:
        connection.close()


def get_rule(database_path: str | Path, rule_id: str) -> RuleResponse:
    """Retrieve a rule identity."""
    connection = connect_database(database_path)
    try:
        return _get_rule(connection, rule_id)
    finally:
        connection.close()


def update_rule_description(
    database_path: str | Path,
    rule_id: str,
    request: RuleDescriptionUpdate,
) -> RuleResponse:
    """Update a user-managed rule's current description."""
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            row = _rule_row(connection, rule_id)
            if row is None:
                raise RuleNotFoundError(rule_id)
            if row["system_key"] is not None:
                raise SystemManagedRuleError(rule_id)
            connection.execute(
                "UPDATE validation_rules SET description = ? WHERE rule_id = ?",
                (request.description or "", rule_id),
            )
            return _get_rule(connection, rule_id)
    finally:
        connection.close()


def create_rule_version(
    database_path: str | Path,
    rule_id: str,
    request: RuleVersionCreate,
) -> RuleVersionResponse:
    """Validate, persist, and activate a new immutable user rule version."""
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            rule = _rule_row(connection, rule_id)
            if rule is None:
                raise RuleNotFoundError(rule_id)
            if rule["system_key"] is not None:
                raise SystemManagedRuleError(rule_id)
            schema = _active_schema(connection, rule["dataset_id"])
            reference_schema = None
            reference_proofs: list[UniquenessRuleProof] = []
            if rule["rule_type"] == "referential_integrity":
                if request.reference_dataset_id is None:
                    raise RuleConfigurationError(
                        "reference_dataset_id is required for referential_integrity"
                    )
                _require_dataset(connection, request.reference_dataset_id)
                reference_schema = _active_schema(connection, request.reference_dataset_id)
                reference_proofs = _active_uniqueness_proofs(
                    connection, request.reference_dataset_id
                )
            elif request.reference_dataset_id is not None:
                raise RuleConfigurationError(
                    "reference_dataset_id is only valid for referential_integrity rules"
                )

            try:
                normalized_configuration = validate_rule_configuration(
                    rule["rule_type"],
                    request.configuration,
                    schema,
                    reference_dataset_id=request.reference_dataset_id,
                    reference_schema=reference_schema,
                    reference_uniqueness_rules=reference_proofs,
                )
            except (TypeError, ValueError) as exc:
                raise RuleConfigurationError(str(exc)) from exc

            if rule["rule_type"] == "uniqueness" and request.enabled:
                _reject_system_uniqueness_conflict(
                    connection,
                    rule["dataset_id"],
                    normalized_configuration,
                )

            return _insert_rule_version(
                connection,
                rule,
                normalized_configuration,
                request.severity,
                request.enabled,
                request.blocks_record,
                request.reference_dataset_id,
                _utc_timestamp(),
            )
    finally:
        connection.close()


def list_rule_versions(
    database_path: str | Path, rule_id: str
) -> list[RuleVersionResponse]:
    """List immutable versions for a rule."""
    connection = connect_database(database_path)
    try:
        _require_rule(connection, rule_id)
        rows = connection.execute(
            """
            SELECT version.rule_version_id
            FROM rule_versions AS version
            WHERE version.rule_id = ?
            ORDER BY version.version
            """,
            (rule_id,),
        ).fetchall()
        return [_get_rule_version(connection, rule_id, row["rule_version_id"]) for row in rows]
    finally:
        connection.close()


def get_rule_version(
    database_path: str | Path, rule_id: str, version: int
) -> RuleVersionResponse:
    """Retrieve one historical rule version."""
    connection = connect_database(database_path)
    try:
        row = connection.execute(
            """
            SELECT rule_version_id
            FROM rule_versions
            WHERE rule_id = ? AND version = ?
            """,
            (rule_id, version),
        ).fetchone()
        if row is None:
            _require_rule(connection, rule_id)
            raise RuleVersionNotFoundError(version)
        return _get_rule_version(connection, rule_id, row["rule_version_id"])
    finally:
        connection.close()


def activate_rule_version(
    database_path: str | Path, rule_id: str, version: int
) -> RuleVersionResponse:
    """Activate an existing user rule version without changing its snapshot."""
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            rule = _rule_row(connection, rule_id)
            if rule is None:
                raise RuleNotFoundError(rule_id)
            if rule["system_key"] is not None:
                raise SystemManagedRuleError(rule_id)
            row = connection.execute(
                """
                SELECT rule_version_id, dataset_id, configuration_json,
                       enabled, reference_dataset_id
                FROM rule_versions
                WHERE rule_id = ? AND version = ?
                """,
                (rule_id, version),
            ).fetchone()
            if row is None:
                raise RuleVersionNotFoundError(version)
            if rule["rule_type"] == "uniqueness" and row["enabled"]:
                configuration = _unwrap_configuration(row["configuration_json"])
                _reject_system_uniqueness_conflict(
                    connection, row["dataset_id"], configuration
                )
            timestamp = _utc_timestamp()
            connection.execute(
                """
                INSERT INTO validation_rule_active_versions
                    (rule_id, dataset_id, rule_version_id, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(rule_id) DO UPDATE SET
                    dataset_id = excluded.dataset_id,
                    rule_version_id = excluded.rule_version_id,
                    updated_at = excluded.updated_at
                """,
                (rule_id, row["dataset_id"], row["rule_version_id"], timestamp),
            )
            return _get_rule_version(connection, rule_id, row["rule_version_id"])
    finally:
        connection.close()


def sync_system_uniqueness_rules(
    connection: sqlite3.Connection,
    dataset_id: str,
    schema: DatasetSchemaDocument,
    timestamp: str,
) -> None:
    """Synchronize system key rules within the caller's schema activation transaction."""
    desired = _desired_system_rules(schema)
    _check_user_rule_conflicts(connection, dataset_id, desired)

    existing_rows = connection.execute(
        """
        SELECT rule_id, dataset_id, rule_name, system_key, description
        FROM validation_rules
        WHERE dataset_id = ? AND system_key IS NOT NULL
        """,
        (dataset_id,),
    ).fetchall()
    existing = {row["system_key"]: row for row in existing_rows}

    for system_key, configuration in desired.items():
        rule = existing.get(system_key)
        if rule is None:
            rule_id = str(uuid.uuid4())
            rule_name = _system_rule_name(connection, dataset_id, system_key, rule_id)
            connection.execute(
                """
                INSERT INTO validation_rules
                    (rule_id, dataset_id, rule_name, rule_type, description, system_key)
                VALUES (?, ?, ?, 'uniqueness', '', ?)
                """,
                (rule_id, dataset_id, rule_name, system_key),
            )
            rule = {
                "rule_id": rule_id,
                "dataset_id": dataset_id,
                "rule_name": rule_name,
                "system_key": system_key,
                "description": "",
            }
        active = _active_version_for_rule(connection, rule["rule_id"])
        if active is not None and _system_version_matches(active, configuration, enabled=True):
            continue
        _insert_system_version(
            connection, rule, configuration, enabled=True, timestamp=timestamp
        )

    for system_key, rule in existing.items():
        if system_key in desired:
            continue
        active = _active_version_for_rule(connection, rule["rule_id"])
        if active is None or not active["enabled"]:
            continue
        configuration = _unwrap_configuration(active["configuration_json"])
        _insert_system_version(
            connection, rule, configuration, enabled=False, timestamp=timestamp
        )


def _insert_rule_version(
    connection: sqlite3.Connection,
    rule: sqlite3.Row,
    configuration: dict[str, object],
    severity: str,
    enabled: bool,
    blocks_record: bool,
    reference_dataset_id: str | None,
    timestamp: str,
) -> RuleVersionResponse:
    version_id = str(uuid.uuid4())
    version = connection.execute(
        "SELECT COALESCE(MAX(version), 0) + 1 FROM rule_versions WHERE rule_id = ?",
        (rule["rule_id"],),
    ).fetchone()[0]
    envelope = {
        "format_version": 1,
        "description_snapshot": rule["description"] or None,
        "rule": configuration,
    }
    connection.execute(
        """
        INSERT INTO rule_versions
            (rule_version_id, rule_id, dataset_id, version, configuration_json,
             severity, enabled, reference_dataset_id, created_at, blocks_record)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            version_id,
            rule["rule_id"],
            rule["dataset_id"],
            version,
            _canonical_json(envelope),
            severity,
            int(enabled),
            reference_dataset_id,
            timestamp,
            int(blocks_record),
        ),
    )
    connection.execute(
        """
        INSERT INTO validation_rule_active_versions
            (rule_id, dataset_id, rule_version_id, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(rule_id) DO UPDATE SET
            dataset_id = excluded.dataset_id,
            rule_version_id = excluded.rule_version_id,
            updated_at = excluded.updated_at
        """,
        (rule["rule_id"], rule["dataset_id"], version_id, timestamp),
    )
    return _get_rule_version(connection, rule["rule_id"], version_id)


def _insert_system_version(
    connection: sqlite3.Connection,
    rule: sqlite3.Row | dict[str, str],
    configuration: dict[str, object],
    *,
    enabled: bool,
    timestamp: str,
) -> None:
    _insert_rule_version(
        connection,
        rule,
        configuration,
        "error",
        enabled,
        True,
        None,
        timestamp,
    )


def _desired_system_rules(
    schema: DatasetSchemaDocument,
) -> dict[str, dict[str, object]]:
    desired: dict[str, dict[str, object]] = {}
    primary_key = schema.primary_key
    primary_identity = None
    if primary_key:
        primary_identity = tuple(sorted(normalize_column_name(name) for name in primary_key))
        desired["primary_key"] = {
            "columns": primary_key,
            "null_policy": "reject",
        }
    for key in schema.business_keys:
        identity = tuple(sorted(normalize_column_name(name) for name in key))
        if identity == primary_identity:
            continue
        system_key = canonical_business_key_fingerprint(key, "reject")
        desired[system_key] = {"columns": key, "null_policy": "reject"}
    return desired


def _check_user_rule_conflicts(
    connection: sqlite3.Connection,
    dataset_id: str,
    desired: dict[str, dict[str, object]],
) -> None:
    active_user_rules = connection.execute(
        """
        SELECT rv.configuration_json, rv.rule_version_id
        FROM validation_rules AS rule
        JOIN validation_rule_active_versions AS active
          ON active.rule_id = rule.rule_id
        JOIN rule_versions AS rv
          ON rv.rule_version_id = active.rule_version_id
        WHERE rule.dataset_id = ?
          AND rule.system_key IS NULL
          AND rule.rule_type = 'uniqueness'
          AND rv.enabled = 1
        """,
        (dataset_id,),
    ).fetchall()
    for active_rule in active_user_rules:
        configuration = _unwrap_configuration(active_rule["configuration_json"])
        if not isinstance(configuration, dict):
            continue
        try:
            identity = canonical_uniqueness_identity(
                configuration["columns"], configuration["null_policy"]
            )
        except (KeyError, TypeError, ValueError):
            continue
        for system_key, system_configuration in desired.items():
            if identity == canonical_uniqueness_identity(
                system_configuration["columns"], system_configuration["null_policy"]
            ):
                raise SystemRuleConflictError(system_key)


def _reject_system_uniqueness_conflict(
    connection: sqlite3.Connection,
    dataset_id: str,
    configuration: dict[str, object],
) -> None:
    identity = canonical_uniqueness_identity(
        configuration["columns"], configuration["null_policy"]
    )
    rows = connection.execute(
        """
        SELECT rv.configuration_json
        FROM validation_rules AS rule
        JOIN validation_rule_active_versions AS active
          ON active.rule_id = rule.rule_id
        JOIN rule_versions AS rv
          ON rv.rule_version_id = active.rule_version_id
        WHERE rule.dataset_id = ?
          AND rule.system_key IS NOT NULL
          AND rule.rule_type = 'uniqueness'
          AND rv.enabled = 1
        """,
        (dataset_id,),
    ).fetchall()
    for row in rows:
        system_configuration = _unwrap_configuration(row["configuration_json"])
        if not isinstance(system_configuration, dict):
            continue
        try:
            system_identity = canonical_uniqueness_identity(
                system_configuration["columns"], system_configuration["null_policy"]
            )
        except (KeyError, TypeError, ValueError):
            continue
        if identity == system_identity:
            raise RuleVersionConflictError(
                "An equivalent enabled system uniqueness rule already exists."
            )


def _system_version_matches(
    active: sqlite3.Row,
    configuration: dict[str, object],
    *,
    enabled: bool,
) -> bool:
    active_configuration = _unwrap_configuration(active["configuration_json"])
    if not isinstance(active_configuration, dict):
        return False
    try:
        same_configuration = canonical_uniqueness_identity(
            active_configuration["columns"], active_configuration["null_policy"]
        ) == canonical_uniqueness_identity(
            configuration["columns"], configuration["null_policy"]
        )
    except (KeyError, TypeError, ValueError):
        same_configuration = False
    return (
        same_configuration
        and bool(active["enabled"]) is enabled
        and active["severity"] == "error"
        and bool(active["blocks_record"])
        and active["reference_dataset_id"] is None
    )


def _active_version_for_rule(
    connection: sqlite3.Connection, rule_id: str
) -> sqlite3.Row | None:
    return connection.execute(
        """
        SELECT rv.rule_version_id, rv.configuration_json, rv.severity,
               rv.enabled, rv.blocks_record, rv.reference_dataset_id
        FROM validation_rule_active_versions AS active
        JOIN rule_versions AS rv
          ON rv.rule_version_id = active.rule_version_id
        WHERE active.rule_id = ?
        """,
        (rule_id,),
    ).fetchone()


def _active_schema(
    connection: sqlite3.Connection, dataset_id: str
) -> DatasetSchemaDocument:
    row = connection.execute(
        """
        SELECT schema.schema_json
        FROM dataset_active_schema_versions AS active
        JOIN dataset_schema_versions AS schema
          ON schema.schema_version_id = active.schema_version_id
         AND schema.dataset_id = active.dataset_id
        WHERE active.dataset_id = ?
        """,
        (dataset_id,),
    ).fetchone()
    if row is None:
        raise ActiveSchemaRequiredError(dataset_id)
    return DatasetSchemaDocument.model_validate_json(row["schema_json"])


def _active_uniqueness_proofs(
    connection: sqlite3.Connection, dataset_id: str
) -> list[UniquenessRuleProof]:
    rows = connection.execute(
        """
        SELECT rule.rule_type, rv.configuration_json
        FROM validation_rules AS rule
        JOIN validation_rule_active_versions AS active
          ON active.rule_id = rule.rule_id
        JOIN rule_versions AS rv
          ON rv.rule_version_id = active.rule_version_id
        WHERE rule.dataset_id = ? AND rule.rule_type = 'uniqueness' AND rv.enabled = 1
        """,
        (dataset_id,),
    ).fetchall()
    proofs = []
    for row in rows:
        configuration = _unwrap_configuration(row["configuration_json"])
        if not isinstance(configuration, dict):
            continue
        try:
            proofs.append(
                UniquenessRuleProof(
                    columns=configuration["columns"],
                    enabled=True,
                    null_policy=configuration["null_policy"],
                )
            )
        except (KeyError, TypeError, ValueError):
            continue
    return proofs


def _unwrap_configuration(configuration_json: str) -> dict[str, Any]:
    value = json.loads(configuration_json)
    if isinstance(value, dict) and "rule" in value:
        return value["rule"]
    return value


def _get_rule(connection: sqlite3.Connection, rule_id: str) -> RuleResponse:
    row = connection.execute(
        """
        SELECT rule.rule_id, rule.dataset_id, rule.rule_name, rule.rule_type,
               rule.description, rule.system_key,
               active.rule_version_id, active_version.version AS active_version
        FROM validation_rules AS rule
        LEFT JOIN validation_rule_active_versions AS active
          ON active.rule_id = rule.rule_id
        LEFT JOIN rule_versions AS active_version
          ON active_version.rule_version_id = active.rule_version_id
        WHERE rule.rule_id = ?
        """,
        (rule_id,),
    ).fetchone()
    if row is None:
        raise RuleNotFoundError(rule_id)
    active_version = None
    if row["rule_version_id"] is not None:
        active_version = ActiveRuleVersionInfo(
            rule_version_id=row["rule_version_id"],
            version=row["active_version"],
        )
    return RuleResponse(
        rule_id=row["rule_id"],
        dataset_id=row["dataset_id"],
        name=row["rule_name"],
        rule_type=row["rule_type"],
        description=row["description"] or None,
        system_key=row["system_key"],
        system_managed=row["system_key"] is not None,
        active_version=active_version,
    )


def _get_rule_version(
    connection: sqlite3.Connection, rule_id: str, rule_version_id: str
) -> RuleVersionResponse:
    row = connection.execute(
        """
        SELECT rv.rule_version_id, rv.rule_id, rv.version, rv.configuration_json,
               rv.severity, rv.enabled, rv.blocks_record, rv.reference_dataset_id,
               rv.created_at,
               CASE WHEN active.rule_version_id IS NULL THEN 0 ELSE 1 END AS active
        FROM rule_versions AS rv
        LEFT JOIN validation_rule_active_versions AS active
          ON active.rule_id = rv.rule_id
         AND active.rule_version_id = rv.rule_version_id
        WHERE rv.rule_id = ? AND rv.rule_version_id = ?
        """,
        (rule_id, rule_version_id),
    ).fetchone()
    if row is None:
        raise RuleVersionNotFoundError(rule_version_id)
    return RuleVersionResponse(
        rule_version_id=row["rule_version_id"],
        rule_id=row["rule_id"],
        version=row["version"],
        configuration_json=json.loads(row["configuration_json"]),
        severity=row["severity"],
        enabled=bool(row["enabled"]),
        blocks_record=bool(row["blocks_record"]),
        reference_dataset_id=row["reference_dataset_id"],
        created_at=row["created_at"],
        active=bool(row["active"]),
    )


def _rule_row(connection: sqlite3.Connection, rule_id: str) -> sqlite3.Row | None:
    return connection.execute(
        """
        SELECT rule_id, dataset_id, rule_name, rule_type, description, system_key
        FROM validation_rules WHERE rule_id = ?
        """,
        (rule_id,),
    ).fetchone()


def _require_rule(connection: sqlite3.Connection, rule_id: str) -> sqlite3.Row:
    row = _rule_row(connection, rule_id)
    if row is None:
        raise RuleNotFoundError(rule_id)
    return row


def _require_dataset(connection: sqlite3.Connection, dataset_id: str) -> None:
    if connection.execute(
        "SELECT 1 FROM datasets WHERE dataset_id = ?", (dataset_id,)
    ).fetchone() is None:
        raise DatasetNotFoundError(dataset_id)


def _system_rule_name(
    connection: sqlite3.Connection,
    dataset_id: str,
    system_key: str,
    rule_id: str,
) -> str:
    name = f"System uniqueness {system_key}"
    if connection.execute(
        "SELECT 1 FROM validation_rules WHERE dataset_id = ? AND rule_name = ?",
        (dataset_id, name),
    ).fetchone():
        name = f"{name} [{rule_id[:8]}]"
    return name


def _canonical_json(value: dict[str, object]) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _utc_timestamp() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )
