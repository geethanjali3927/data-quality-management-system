"""API tests for user-managed and schema-derived validation rules."""

import asyncio
import json
import sqlite3
from typing import Any
from urllib.parse import urlsplit

import pytest

from app.database.connection import connect_database
from app.database.initialize import initialize_database
from app.main import app
from app.schemas.rules import canonical_business_key_fingerprint


@pytest.fixture
def api_database(database_path):
    """Provide an isolated initialized database to the manual ASGI helper."""
    initialize_database(database_path)
    app.state.database_path = database_path
    return database_path


async def _request_asgi(
    method: str,
    url: str,
    body: dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any] | list[Any]]:
    messages: list[dict[str, Any]] = []
    request_body = json.dumps(body).encode("utf-8") if body is not None else b""
    request_sent = False
    parsed_url = urlsplit(url)

    async def receive() -> dict[str, Any]:
        nonlocal request_sent
        if not request_sent:
            request_sent = True
            return {"type": "http.request", "body": request_body, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message: dict[str, Any]) -> None:
        messages.append(message)

    headers = [(b"host", b"testserver"), (b"accept", b"application/json")]
    if body is not None:
        headers.append((b"content-type", b"application/json"))
    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": parsed_url.path,
        "raw_path": parsed_url.path.encode("ascii"),
        "query_string": parsed_url.query.encode("ascii"),
        "root_path": "",
        "headers": headers,
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    await app(scope, receive, send)
    status_code = next(
        message["status"]
        for message in messages
        if message["type"] == "http.response.start"
    )
    response_body = b"".join(
        message.get("body", b"")
        for message in messages
        if message["type"] == "http.response.body"
    )
    return status_code, json.loads(response_body) if response_body else {}


def _request(
    method: str, url: str, body: dict[str, Any] | None = None
) -> tuple[int, dict[str, Any] | list[Any]]:
    return asyncio.run(_request_asgi(method, url, body))


def _assert_error(
    response: dict[str, Any] | list[Any], code: str
) -> None:
    assert isinstance(response, dict)
    assert response["error"]["code"] == code
    assert isinstance(response["error"]["message"], str)


def _schema(
    *,
    columns: list[dict[str, Any]] | None = None,
    primary_key: list[str] | None = None,
    business_keys: list[list[str]] | None = None,
) -> dict[str, Any]:
    return {
        "format_version": 1,
        "columns": columns
        if columns is not None
        else [
            {"name": "id", "type": "integer", "required": True, "nullable": False},
            {"name": "email", "type": "string"},
            {"name": "created", "type": "datetime"},
            {"name": "region", "type": "string"},
        ],
        "primary_key": primary_key if primary_key is not None else ["id"],
        "business_keys": business_keys if business_keys is not None else [],
    }


def _dataset(
    name: str,
    *,
    columns: list[dict[str, Any]] | None = None,
    primary_key: list[str] | None = None,
    business_keys: list[list[str]] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    status_code, dataset = _request(
        "POST", "/api/datasets", {"name": name, "description": None}
    )
    assert status_code == 201
    assert isinstance(dataset, dict)
    status_code, schema = _request(
        "POST",
        f"/api/datasets/{dataset['dataset_id']}/schemas",
        _schema(
            columns=columns,
            primary_key=primary_key,
            business_keys=business_keys,
        ),
    )
    assert status_code == 201
    assert isinstance(schema, dict)
    return dataset, schema


def _rule(
    dataset_id: str,
    name: str,
    rule_type: str,
) -> dict[str, Any]:
    status_code, response = _request(
        "POST",
        f"/api/datasets/{dataset_id}/rules",
        {"name": name, "rule_type": rule_type},
    )
    assert status_code == 201
    assert isinstance(response, dict)
    return response


def _create_version(
    rule_id: str,
    configuration: dict[str, Any],
    *,
    severity: str = "error",
    enabled: bool = True,
    blocks_record: bool = False,
    reference_dataset_id: str | None = None,
):
    return _request(
        "POST",
        f"/api/rules/{rule_id}/versions",
        {
            "configuration": configuration,
            "severity": severity,
            "enabled": enabled,
            "blocks_record": blocks_record,
            "reference_dataset_id": reference_dataset_id,
        },
    )


def test_rule_create_list_get_and_description_update(api_database) -> None:
    dataset, _ = _dataset("Rules")
    rule = _rule(dataset["dataset_id"], "Required email", "completeness")

    status_code, listed = _request(
        "GET", f"/api/datasets/{dataset['dataset_id']}/rules"
    )
    assert status_code == 200
    assert isinstance(listed, list)
    assert listed[0]["rule_id"] == rule["rule_id"]

    status_code, fetched = _request("GET", f"/api/rules/{rule['rule_id']}")
    assert status_code == 200
    assert fetched["rule_id"] == rule["rule_id"]

    status_code, updated = _request(
        "PATCH",
        f"/api/rules/{rule['rule_id']}",
        {"description": "Email must be present."},
    )
    assert status_code == 200
    assert updated["description"] == "Email must be present."

    assert _request(
        "POST",
        f"/api/datasets/{dataset['dataset_id']}/rules",
        {"name": "Required email", "rule_type": "completeness"},
    )[0] == 409
    status_code, missing = _request("GET", "/api/rules/missing")
    assert status_code == 404
    _assert_error(missing, "RULE_NOT_FOUND")


@pytest.mark.parametrize(
    ("rule_type", "configuration"),
    [
        ("completeness", {"columns": ["email"]}),
        ("uniqueness", {"columns": ["email"], "null_policy": "reject"}),
        (
            "range",
            {
                "column": "id",
                "value_type": "integer",
                "minimum": 1,
                "null_policy": "reject",
            },
        ),
        (
            "freshness",
            {
                "column": "created",
                "maximum_age": 2,
                "unit": "hours",
                "null_policy": "allow",
                "future_timestamp_policy": "reject",
                "malformed_value_policy": "warn",
            },
        ),
        (
            "custom",
            {
                "expression": {
                    "all": [
                        {"column": "id", "op": "gte", "value": 1},
                        {"column": "email", "op": "is_not_null"},
                    ]
                }
            },
        ),
    ],
)
def test_supported_rule_types_create_activated_versions(
    api_database, rule_type: str, configuration: dict[str, Any]
) -> None:
    dataset, _ = _dataset(f"Dataset {rule_type}")
    rule = _rule(dataset["dataset_id"], f"Rule {rule_type}", rule_type)

    status_code, version = _create_version(
        rule["rule_id"],
        configuration,
        severity="warning",
        enabled=True,
    )

    assert status_code == 201
    assert isinstance(version, dict)
    assert version["version"] == 1
    assert version["active"] is True
    assert version["severity"] == "warning"
    assert version["configuration_json"]["format_version"] == 1
    assert version["configuration_json"]["description_snapshot"] is None
    for key, value in configuration.items():
        assert version["configuration_json"]["rule"][key] == value


@pytest.mark.parametrize(
    ("rule_type", "configuration", "reference_dataset_id"),
    [
        ("completeness", {"columns": ["unknown"]}, None),
        ("range", {"column": "email", "value_type": "integer", "minimum": 1, "null_policy": "reject"}, None),
        ("custom", {"expression": {"column": "email", "op": "call", "value": "x"}}, None),
        ("custom", {"expression": {"all": []}}, None),
        ("uniqueness", {"columns": ["email"], "null_policy": "reject", "extra": 1}, None),
        ("referential_integrity", {"columns": ["email"], "reference_columns": ["email"], "null_policy": "reject"}, None),
    ],
)
def test_invalid_rule_configurations_return_422(
    api_database,
    rule_type: str,
    configuration: dict[str, Any],
    reference_dataset_id: str | None,
) -> None:
    dataset, _ = _dataset(f"Invalid {rule_type}")
    rule = _rule(dataset["dataset_id"], f"Rule {rule_type}", rule_type)

    status_code, response = _create_version(
        rule["rule_id"],
        configuration,
        reference_dataset_id=reference_dataset_id,
    )
    assert status_code == 422
    _assert_error(response, "INVALID_RULE_CONFIGURATION")


def test_version_activation_history_and_trigger_immutability(api_database) -> None:
    dataset, _ = _dataset("Version history")
    rule = _rule(dataset["dataset_id"], "Range", "range")
    _, first = _create_version(
        rule["rule_id"],
        {"column": "id", "value_type": "integer", "minimum": 1, "null_policy": "reject"},
    )
    _, second = _create_version(
        rule["rule_id"],
        {"column": "id", "value_type": "integer", "minimum": 2, "null_policy": "reject"},
    )
    assert first["active"] is True
    assert second["active"] is True

    status_code, historical = _request(
        "GET", f"/api/rules/{rule['rule_id']}/versions/1"
    )
    assert status_code == 200
    assert historical["configuration_json"]["rule"]["minimum"] == 1
    status_code, versions = _request(
        "GET", f"/api/rules/{rule['rule_id']}/versions"
    )
    assert status_code == 200
    assert [(item["version"], item["active"]) for item in versions] == [
        (1, False),
        (2, True),
    ]

    status_code, activated = _request(
        "POST", f"/api/rules/{rule['rule_id']}/versions/1/activate"
    )
    assert status_code == 200
    assert activated["active"] is True

    connection = connect_database(api_database)
    try:
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            connection.execute(
                "UPDATE rule_versions SET severity = 'info' WHERE rule_version_id = ?",
                (second["rule_version_id"],),
            )
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            connection.execute(
                "DELETE FROM rule_versions WHERE rule_version_id = ?",
                (second["rule_version_id"],),
            )
    finally:
        connection.close()


def test_rule_version_requires_active_schema_and_references_valid_dataset(api_database) -> None:
    status_code, dataset = _request(
        "POST", "/api/datasets", {"name": "Without schema"}
    )
    assert status_code == 201
    rule = _rule(dataset["dataset_id"], "Rule", "completeness")
    status_code, response = _create_version(
        rule["rule_id"], {"columns": ["id"]}
    )
    assert status_code == 409
    _assert_error(response, "ACTIVE_SCHEMA_REQUIRED")

    with_schema, _ = _dataset("Reference target")
    ref_rule = _rule(with_schema["dataset_id"], "FK", "referential_integrity")
    status_code, response = _create_version(
        ref_rule["rule_id"],
        {"columns": ["email"], "reference_columns": ["email"], "null_policy": "allow"},
        reference_dataset_id="missing",
    )
    assert status_code == 404
    _assert_error(response, "REFERENCE_DATASET_NOT_FOUND")


def test_referential_integrity_accepts_complete_reference_composite_unique_rule(
    api_database,
) -> None:
    target, _ = _dataset("FK source")
    reference, _ = _dataset(
        "FK reference",
        columns=[
            {"name": "id", "type": "integer", "required": True, "nullable": False},
            {"name": "tenant", "type": "string"},
            {"name": "code", "type": "string"},
        ],
        primary_key=["id"],
    )
    unique = _rule(reference["dataset_id"], "Tenant code unique", "uniqueness")
    status_code, proof = _create_version(
        unique["rule_id"],
        {"columns": ["tenant", "code"], "null_policy": "ignore"},
        enabled=True,
    )
    assert status_code == 201

    foreign_key = _rule(target["dataset_id"], "Tenant code reference", "referential_integrity")
    status_code, response = _create_version(
        foreign_key["rule_id"],
        {
            "columns": ["region", "email"],
            "reference_columns": ["tenant", "code"],
            "null_policy": "allow",
        },
        reference_dataset_id=reference["dataset_id"],
    )
    assert status_code == 201
    assert response["reference_dataset_id"] == reference["dataset_id"]
    assert proof["enabled"] is True


def test_rule_version_creation_rolls_back_when_active_pointer_update_fails(
    api_database,
) -> None:
    dataset, _ = _dataset("Rule rollback")
    rule = _rule(dataset["dataset_id"], "Completeness", "completeness")
    connection = connect_database(api_database)
    try:
        connection.execute(
            """
            CREATE TRIGGER reject_rule_active_pointer_update
            BEFORE INSERT ON validation_rule_active_versions
            BEGIN
                SELECT RAISE(ABORT, 'controlled pointer failure');
            END
            """
        )
    finally:
        connection.close()

    status_code, response = _create_version(
        rule["rule_id"], {"columns": ["email"]}
    )
    assert status_code == 500
    _assert_error(response, "INTERNAL_SERVER_ERROR")

    connection = connect_database(api_database)
    try:
        assert connection.execute(
            "SELECT COUNT(*) FROM rule_versions WHERE rule_id = ?",
            (rule["rule_id"],),
        ).fetchone()[0] == 0
        assert connection.execute(
            "SELECT COUNT(*) FROM validation_rule_active_versions WHERE rule_id = ?",
            (rule["rule_id"],),
        ).fetchone()[0] == 0
    finally:
        connection.close()


def test_system_primary_and_business_key_rules_are_stable_and_blocking(api_database) -> None:
    dataset, initial_schema = _dataset(
        "System keys", business_keys=[["email", "region"]]
    )
    dataset_id = dataset["dataset_id"]
    connection = connect_database(api_database)
    try:
        system_rows = connection.execute(
            """
            SELECT rule.rule_id, rule.system_key, rv.configuration_json,
                   rv.severity, rv.enabled, rv.blocks_record
            FROM validation_rules AS rule
            JOIN validation_rule_active_versions AS active
              ON active.rule_id = rule.rule_id
            JOIN rule_versions AS rv
              ON rv.rule_version_id = active.rule_version_id
            WHERE rule.dataset_id = ? AND rule.system_key IS NOT NULL
            ORDER BY rule.system_key
            """,
            (dataset_id,),
        ).fetchall()
        assert {row["system_key"] for row in system_rows} == {
            "primary_key",
            canonical_business_key_fingerprint(["email", "region"]),
        }
        assert all(row["severity"] == "error" for row in system_rows)
        assert all(row["enabled"] == 1 and row["blocks_record"] == 1 for row in system_rows)

        before = {
            row["system_key"]: row["rule_id"] for row in system_rows
        }
        _, updated = _request(
            "POST",
            f"/api/datasets/{dataset_id}/schemas",
            _schema(
                columns=[
                    {"name": "id", "type": "integer", "required": True, "nullable": False},
                    {"name": "email", "type": "string"},
                    {"name": "created", "type": "datetime"},
                    {"name": "region", "type": "string"},
                    {"name": "unrelated", "type": "boolean"},
                ],
                business_keys=[["REGION", "EMAIL"]],
            ),
        )
        assert updated["active"] is True
        after = connection.execute(
            """
            SELECT rule.system_key, rule.rule_id, COUNT(rv.rule_version_id) AS versions
            FROM validation_rules AS rule
            JOIN rule_versions AS rv ON rv.rule_id = rule.rule_id
            WHERE rule.dataset_id = ? AND rule.system_key IS NOT NULL
            GROUP BY rule.system_key, rule.rule_id
            """,
            (dataset_id,),
        ).fetchall()
        assert {row["system_key"]: row["rule_id"] for row in after} == before
        assert all(row["versions"] == 1 for row in after)
        assert initial_schema["version"] == 1
    finally:
        connection.close()


def test_system_business_key_removal_disables_without_deleting(api_database) -> None:
    dataset, _ = _dataset("Removed key", business_keys=[["email"]])
    connection = connect_database(api_database)
    try:
        system_key = connection.execute(
            "SELECT system_key FROM validation_rules "
            "WHERE dataset_id = ? AND system_key LIKE 'business_key:v1:%'",
            (dataset["dataset_id"],),
        ).fetchone()["system_key"]
    finally:
        connection.close()

    status_code, new_schema = _request(
        "POST",
        f"/api/datasets/{dataset['dataset_id']}/schemas",
        _schema(),
    )
    assert status_code == 201
    connection = connect_database(api_database)
    try:
        rule = connection.execute(
            "SELECT rule_id FROM validation_rules WHERE dataset_id = ? AND system_key = ?",
            (dataset["dataset_id"], system_key),
        ).fetchone()
        versions = connection.execute(
            "SELECT enabled, blocks_record FROM rule_versions WHERE rule_id = ? ORDER BY version",
            (rule["rule_id"],),
        ).fetchall()
        active = connection.execute(
            """
            SELECT rv.enabled FROM validation_rule_active_versions AS pointer
            JOIN rule_versions AS rv ON rv.rule_version_id = pointer.rule_version_id
            WHERE pointer.rule_id = ?
            """,
            (rule["rule_id"],),
        ).fetchone()
        assert len(versions) == 2
        assert versions[0]["enabled"] == 1
        assert versions[1]["enabled"] == 0
        assert active["enabled"] == 0
        assert new_schema["version"] == 2
    finally:
        connection.close()


def test_system_schema_activation_conflict_rolls_back_all_changes(api_database) -> None:
    dataset, _ = _dataset("System conflict")
    custom = _rule(dataset["dataset_id"], "Email unique", "uniqueness")
    status_code, _ = _create_version(
        custom["rule_id"],
        {"columns": ["email"], "null_policy": "reject"},
    )
    assert status_code == 201

    status_code, response = _request(
        "POST",
        f"/api/datasets/{dataset['dataset_id']}/schemas",
        _schema(
            columns=[
                {"name": "id", "type": "integer"},
                {"name": "email", "type": "string", "required": True, "nullable": False},
                {"name": "created", "type": "datetime"},
                {"name": "region", "type": "string"},
            ],
            primary_key=["email"],
        ),
    )
    assert status_code == 409
    _assert_error(response, "SYSTEM_UNIQUENESS_CONFLICT")

    connection = connect_database(api_database)
    try:
        assert connection.execute(
            "SELECT COUNT(*) FROM dataset_schema_versions WHERE dataset_id = ?",
            (dataset["dataset_id"],),
        ).fetchone()[0] == 1
        assert connection.execute(
            "SELECT schema.version FROM dataset_active_schema_versions AS active "
            "JOIN dataset_schema_versions AS schema "
            "ON schema.schema_version_id = active.schema_version_id "
            "WHERE active.dataset_id = ?",
            (dataset["dataset_id"],),
        ).fetchone()["version"] == 1
    finally:
        connection.close()


def test_user_uniqueness_conflict_with_active_system_rule_and_system_api_protection(
    api_database,
) -> None:
    dataset, _ = _dataset("User conflict")
    user_rule = _rule(dataset["dataset_id"], "Duplicate id check", "uniqueness")
    status_code, response = _create_version(
        user_rule["rule_id"],
        {"columns": ["ID"], "null_policy": "reject"},
    )
    assert status_code == 409
    _assert_error(response, "SYSTEM_UNIQUENESS_CONFLICT")

    connection = connect_database(api_database)
    try:
        system_rule_id = connection.execute(
            "SELECT rule_id FROM validation_rules "
            "WHERE dataset_id = ? AND system_key = 'primary_key'",
            (dataset["dataset_id"],),
        ).fetchone()["rule_id"]
    finally:
        connection.close()

    status_code, response = _request(
        "PATCH",
        f"/api/rules/{system_rule_id}",
        {"description": "user edit"},
    )
    assert status_code == 409
    _assert_error(response, "SYSTEM_MANAGED_RULE")
    status_code, response = _request(
        "POST",
        f"/api/rules/{system_rule_id}/versions/1/activate",
    )
    assert status_code == 409
    _assert_error(response, "SYSTEM_MANAGED_RULE")


def test_active_unique_reference_rule_requires_compatible_null_policy(api_database) -> None:
    target, _ = _dataset("Null policy source")
    reference, _ = _dataset(
        "Null policy target",
        columns=[
            {"name": "id", "type": "integer", "required": True, "nullable": False},
            {"name": "email", "type": "string"},
        ],
    )
    uniqueness = _rule(reference["dataset_id"], "Email unique", "uniqueness")
    status_code, _ = _create_version(
        uniqueness["rule_id"],
        {"columns": ["email"], "null_policy": "reject"},
    )
    assert status_code == 201

    foreign_key = _rule(target["dataset_id"], "Email ref", "referential_integrity")
    status_code, response = _create_version(
        foreign_key["rule_id"],
        {
            "columns": ["email"],
            "reference_columns": ["email"],
            "null_policy": "allow",
        },
        reference_dataset_id=reference["dataset_id"],
    )
    assert status_code == 422
    _assert_error(response, "INVALID_RULE_CONFIGURATION")


def test_database_integrity_after_rule_operations(api_database) -> None:
    dataset, _ = _dataset("Integrity")
    rule = _rule(dataset["dataset_id"], "Completeness", "completeness")
    status_code, _ = _create_version(rule["rule_id"], {"columns": ["email"]})
    assert status_code == 201
    connection = connect_database(api_database)
    try:
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        connection.close()
