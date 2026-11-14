"""API tests for dataset and immutable schema management."""

import asyncio
import json
import sqlite3
from typing import Any
from urllib.parse import urlsplit

import pytest

from app.database.connection import connect_database
from app.database.initialize import initialize_database
from app.main import app


@pytest.fixture
def api_database(database_path):
    """Initialize an isolated database and point the ASGI app at it."""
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
    path = parsed_url.path

    async def receive() -> dict[str, Any]:
        nonlocal request_sent
        if not request_sent:
            request_sent = True
            return {
                "type": "http.request",
                "body": request_body,
                "more_body": False,
            }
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
        "path": path,
        "raw_path": path.encode("ascii"),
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
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any] | list[Any]]:
    return asyncio.run(_request_asgi(method, path, body))


def _error(
    response: dict[str, Any] | list[Any], code: str
) -> None:
    assert isinstance(response, dict)
    assert response["error"]["code"] == code
    assert isinstance(response["error"]["message"], str)


def _valid_schema(
    *,
    columns: list[dict[str, Any]] | None = None,
    primary_key: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "format_version": 1,
        "columns": columns
        if columns is not None
        else [
            {
                "name": "order_id",
                "type": "integer",
                "required": True,
                "nullable": False,
            },
            {"name": "description", "type": "string", "nullable": True},
        ],
        "primary_key": primary_key if primary_key is not None else ["order_id"],
        "business_keys": [],
    }


def _create_dataset(name: str = "Orders") -> dict[str, Any]:
    status_code, response = _request(
        "POST", "/api/datasets", {"name": name, "description": "Initial"}
    )
    assert status_code == 201
    assert isinstance(response, dict)
    return response


def _create_schema(dataset_id: str, schema: dict[str, Any] | None = None):
    return _request(
        "POST",
        f"/api/datasets/{dataset_id}/schemas",
        schema or _valid_schema(),
    )


def test_dataset_creation_and_invalid_name_responses(api_database) -> None:
    status_code, response = _request("POST", "/api/datasets", {"name": "Orders"})

    assert status_code == 201
    assert isinstance(response, dict)
    assert response["name"] == "Orders"
    assert response["description"] is None
    assert response["active_schema_version"] is None
    assert len(response["dataset_id"]) == 36

    for invalid_body in ({}, {"name": ""}, {"name": "   "}):
        invalid_status, invalid_response = _request(
            "POST", "/api/datasets", invalid_body
        )
        assert invalid_status == 422
        _error(invalid_response, "VALIDATION_ERROR")


def test_duplicate_dataset_name_returns_conflict(api_database) -> None:
    _create_dataset()

    status_code, response = _request(
        "POST", "/api/datasets", {"name": "Orders", "description": "duplicate"}
    )

    assert status_code == 409
    _error(response, "DATASET_NAME_CONFLICT")


def test_dataset_listing_retrieval_and_missing_dataset(api_database) -> None:
    first = _create_dataset()
    _create_dataset("Customers")

    status_code, response = _request("GET", "/api/datasets")
    assert status_code == 200
    assert isinstance(response, list)
    assert [row["name"] for row in response] == ["Orders", "Customers"]

    status_code, response = _request(
        "GET", f"/api/datasets/{first['dataset_id']}"
    )
    assert status_code == 200
    assert isinstance(response, dict)
    assert response["dataset_id"] == first["dataset_id"]

    status_code, response = _request("GET", "/api/datasets/not-a-dataset")
    assert status_code == 404
    _error(response, "DATASET_NOT_FOUND")


def test_dataset_description_update_and_immutable_field_rejection(api_database) -> None:
    dataset = _create_dataset()

    status_code, response = _request(
        "PATCH",
        f"/api/datasets/{dataset['dataset_id']}",
        {"description": "Updated description"},
    )
    assert status_code == 200
    assert isinstance(response, dict)
    assert response["description"] == "Updated description"
    assert response["name"] == "Orders"

    status_code, response = _request(
        "PATCH",
        f"/api/datasets/{dataset['dataset_id']}",
        {"description": None},
    )
    assert status_code == 200
    assert isinstance(response, dict)
    assert response["description"] is None

    status_code, response = _request(
        "PATCH",
        f"/api/datasets/{dataset['dataset_id']}",
        {"description": "No", "name": "Changed"},
    )
    assert status_code == 422
    _error(response, "VALIDATION_ERROR")

    status_code, response = _request(
        "PATCH", "/api/datasets/missing", {"description": "No dataset"}
    )
    assert status_code == 404
    _error(response, "DATASET_NOT_FOUND")


def test_schema_creation_auto_activates_and_list_get_show_state(api_database) -> None:
    dataset = _create_dataset()
    dataset_id = dataset["dataset_id"]

    status_code, first = _create_schema(dataset_id)
    assert status_code == 201
    assert isinstance(first, dict)
    assert first["version"] == 1
    assert first["active"] is True
    assert first["schema"]["format_version"] == 1

    status_code, second = _create_schema(
        dataset_id,
        _valid_schema(
            columns=[
                {
                    "name": "order_id",
                    "type": "integer",
                    "required": True,
                    "nullable": False,
                },
                {"name": "customer", "type": "string"},
            ]
        ),
    )
    assert status_code == 201
    assert isinstance(second, dict)
    assert second["version"] == 2
    assert second["active"] is True

    status_code, schemas = _request(
        "GET", f"/api/datasets/{dataset_id}/schemas"
    )
    assert status_code == 200
    assert isinstance(schemas, list)
    assert [item["version"] for item in schemas] == [1, 2]
    assert [item["active"] for item in schemas] == [False, True]

    status_code, historical = _request(
        "GET", f"/api/datasets/{dataset_id}/schemas/1"
    )
    assert status_code == 200
    assert isinstance(historical, dict)
    assert historical["schema"] == first["schema"]
    assert historical["active"] is False

    status_code, dataset_response = _request("GET", f"/api/datasets/{dataset_id}")
    assert status_code == 200
    assert isinstance(dataset_response, dict)
    assert dataset_response["active_schema_version"] == {
        "schema_version_id": second["schema_version_id"],
        "version": 2,
    }


@pytest.mark.parametrize(
    "invalid_schema",
    [
        {"columns": [{"name": "id", "type": "integer"}]},
        {
            "format_version": 1,
            "columns": [
                {"name": "id", "type": "integer"},
                {"name": "ID", "type": "string"},
            ],
        },
        {
            "format_version": 1,
            "columns": [{"name": "id", "type": "integer"}],
            "primary_key": ["id"],
        },
        {
            "format_version": 1,
            "columns": [{"name": "id", "type": "integer", "default": "wrong"}],
        },
        {
            "format_version": True,
            "columns": [{"name": "id", "type": "integer"}],
        },
    ],
)
def test_schema_validation_errors_return_422(
    api_database, invalid_schema: dict[str, Any]
) -> None:
    dataset = _create_dataset()

    status_code, response = _create_schema(dataset["dataset_id"], invalid_schema)

    assert status_code == 422
    _error(response, "VALIDATION_ERROR")


def test_missing_dataset_and_schema_version_return_404(api_database) -> None:
    status_code, response = _create_schema("missing")
    assert status_code == 404
    _error(response, "DATASET_NOT_FOUND")

    dataset = _create_dataset()
    status_code, response = _request(
        "GET", f"/api/datasets/{dataset['dataset_id']}/schemas/1"
    )
    assert status_code == 404
    _error(response, "SCHEMA_VERSION_NOT_FOUND")

    status_code, response = _request("GET", "/api/datasets/missing/schemas")
    assert status_code == 404
    _error(response, "DATASET_NOT_FOUND")


def test_explicit_historical_activation_preserves_schema_versions(api_database) -> None:
    dataset = _create_dataset()
    dataset_id = dataset["dataset_id"]
    _, first = _create_schema(dataset_id)
    _, second = _create_schema(
        dataset_id,
        _valid_schema(
            columns=[
                {
                    "name": "order_id",
                    "type": "integer",
                    "required": True,
                    "nullable": False,
                },
                {"name": "item", "type": "string"},
            ]
        ),
    )
    assert isinstance(first, dict)
    assert isinstance(second, dict)

    status_code, activated = _request(
        "POST", f"/api/datasets/{dataset_id}/schemas/1/activate"
    )
    assert status_code == 200
    assert isinstance(activated, dict)
    assert activated["active"] is True
    assert activated["schema"] == first["schema"]

    status_code, schemas = _request(
        "GET", f"/api/datasets/{dataset_id}/schemas"
    )
    assert status_code == 200
    assert isinstance(schemas, list)
    assert [(item["version"], item["active"]) for item in schemas] == [
        (1, True),
        (2, False),
    ]

    connection = connect_database(api_database)
    try:
        rows = connection.execute(
            """
            SELECT version, schema_json
            FROM dataset_schema_versions
            WHERE dataset_id = ?
            ORDER BY version
            """,
            (dataset_id,),
        ).fetchall()
        assert json.loads(rows[0]["schema_json"]) == first["schema"]
        assert json.loads(rows[1]["schema_json"]) == second["schema"]
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        connection.close()


def test_invalid_activation_returns_404(api_database) -> None:
    dataset = _create_dataset()

    status_code, response = _request(
        "POST", f"/api/datasets/{dataset['dataset_id']}/schemas/1/activate"
    )

    assert status_code == 404
    _error(response, "SCHEMA_VERSION_NOT_FOUND")


def test_schema_creation_rolls_back_if_activation_fails(api_database) -> None:
    dataset = _create_dataset()
    dataset_id = dataset["dataset_id"]
    _, first = _create_schema(dataset_id)
    assert isinstance(first, dict)

    connection = connect_database(api_database)
    try:
        connection.execute(
            """
            CREATE TRIGGER reject_schema_pointer_update
            BEFORE UPDATE ON dataset_active_schema_versions
            BEGIN
                SELECT RAISE(ABORT, 'controlled activation failure');
            END
            """
        )
    finally:
        connection.close()

    status_code, response = _create_schema(
        dataset_id,
        _valid_schema(
            columns=[
                {
                    "name": "order_id",
                    "type": "integer",
                    "required": True,
                    "nullable": False,
                },
                {"name": "new_column", "type": "boolean"},
            ]
        ),
    )
    assert status_code == 409
    _error(response, "SCHEMA_ACTIVATION_CONFLICT")

    connection = connect_database(api_database)
    try:
        versions = connection.execute(
            """
            SELECT version FROM dataset_schema_versions
            WHERE dataset_id = ? ORDER BY version
            """,
            (dataset_id,),
        ).fetchall()
        active = connection.execute(
            "SELECT schema_version_id FROM dataset_active_schema_versions WHERE dataset_id = ?",
            (dataset_id,),
        ).fetchone()
        assert [row["version"] for row in versions] == [1]
        assert active["schema_version_id"] == first["schema_version_id"]
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        connection.close()
