"""CSV ingestion, reporting, and complete Customers/Orders API workflow tests."""

import asyncio
import json
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pytest

from app.database.connection import connect_database
from app.database.initialize import initialize_database
from app.main import app


@pytest.fixture
def api_database(database_path: Path) -> Path:
    initialize_database(database_path)
    app.state.database_path = database_path
    return database_path


async def _request_asgi(
    method: str,
    url: str,
    body: dict[str, Any] | bytes | None = None,
    *,
    content_type: str | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any] | list[Any]]:
    messages: list[dict[str, Any]] = []
    if isinstance(body, dict):
        request_body = json.dumps(body).encode("utf-8")
        content_type = "application/json"
    else:
        request_body = body or b""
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

    request_headers = [(b"host", b"testserver"), (b"accept", b"application/json")]
    if content_type:
        request_headers.append((b"content-type", content_type.encode("ascii")))
    request_headers.extend(
        (key.lower().encode("ascii"), value.encode("ascii"))
        for key, value in (headers or {}).items()
    )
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
        "headers": request_headers,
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
    url: str,
    body: dict[str, Any] | bytes | None = None,
    *,
    content_type: str | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any] | list[Any]]:
    return asyncio.run(
        _request_asgi(
            method, url, body, content_type=content_type, headers=headers
        )
    )


def _upload(
    dataset_id: str,
    filename: str,
    content: bytes,
    *,
    idempotency_key: str | None = None,
) -> tuple[int, dict[str, Any] | list[Any]]:
    boundary = "dqm-test-boundary"
    body = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
        "Content-Type: text/csv\r\n\r\n"
    ).encode() + content + f"\r\n--{boundary}--\r\n".encode()
    headers = {"Idempotency-Key": idempotency_key} if idempotency_key else None
    return _request(
        "POST",
        f"/api/datasets/{dataset_id}/uploads",
        body,
        content_type=f"multipart/form-data; boundary={boundary}",
        headers=headers,
    )


def _make_dataset(
    name: str,
    columns: list[dict[str, Any]],
    primary_key: list[str],
    business_keys: list[list[str]] | None = None,
) -> tuple[str, str]:
    code, dataset = _request(
        "POST", "/api/datasets", {"name": name, "description": None}
    )
    assert code == 201
    schema_body = {
        "format_version": 1,
        "columns": columns,
        "primary_key": primary_key,
        "business_keys": business_keys or [],
    }
    code, schema = _request(
        "POST", f"/api/datasets/{dataset['dataset_id']}/schemas", schema_body
    )
    assert code == 201
    return dataset["dataset_id"], schema["schema_version_id"]


def _create_rule(
    dataset_id: str,
    name: str,
    rule_type: str,
    configuration: dict[str, Any],
    *,
    reference_dataset_id: str | None = None,
    blocks_record: bool = True,
    severity: str = "error",
) -> str:
    code, rule = _request(
        "POST",
        f"/api/datasets/{dataset_id}/rules",
        {"name": name, "rule_type": rule_type},
    )
    assert code == 201
    code, version = _request(
        "POST",
        f"/api/rules/{rule['rule_id']}/versions",
        {
            "configuration": configuration,
            "severity": severity,
            "enabled": True,
            "blocks_record": blocks_record,
            "reference_dataset_id": reference_dataset_id,
        },
    )
    assert code == 201
    return rule["rule_id"]


def _wait_for_run(run_id: str) -> dict[str, Any]:
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        code, result = _request("GET", f"/api/runs/{run_id}/status")
        assert code == 200
        if result["status"] in {"succeeded", "failed", "cancelled"}:
            return result
        time.sleep(0.02)
    raise AssertionError(f"Pipeline run did not finish in time: {run_id}")


def _upload_and_wait(
    dataset_id: str, filename: str, content: bytes
) -> tuple[dict[str, Any], dict[str, Any]]:
    code, submitted = _upload(dataset_id, filename, content)
    assert code == 202
    assert isinstance(submitted, dict)
    return submitted, _wait_for_run(submitted["run_id"])


def test_customers_orders_csv_workflow_and_reporting(api_database: Path) -> None:
    customers_id, _ = _make_dataset(
        "Customers",
        [
            {"name": "customer_id", "type": "integer", "required": True, "nullable": False},
            {"name": "email", "type": "string", "required": True, "nullable": False},
            {"name": "created_at", "type": "datetime", "nullable": True},
        ],
        ["customer_id"],
        [["email"]],
    )
    orders_id, _ = _make_dataset(
        "Orders",
        [
            {"name": "order_id", "type": "integer", "required": True, "nullable": False},
            {"name": "customer_id", "type": "integer", "required": True, "nullable": False},
            {"name": "order_date", "type": "date", "required": True, "nullable": False},
            {"name": "amount", "type": "number", "required": True, "nullable": False},
            {"name": "created_at", "type": "datetime", "required": True, "nullable": False},
        ],
        ["order_id"],
    )

    _create_rule(
        customers_id,
        "Customer email required",
        "completeness",
        {"columns": ["email"], "treat_null_as_missing": True},
    )
    rule_ids = {
        _create_rule(
            orders_id,
            "Order amount required",
            "completeness",
            {"columns": ["amount"], "treat_null_as_missing": True},
        ),
        _create_rule(
            orders_id,
            "Unique order date",
            "uniqueness",
            {"columns": ["order_date"], "null_policy": "reject"},
            blocks_record=False,
            severity="warning",
        ),
        _create_rule(
            orders_id,
            "Known customer",
            "referential_integrity",
            {
                "columns": ["customer_id"],
                "reference_columns": ["customer_id"],
                "null_policy": "reject",
            },
            reference_dataset_id=customers_id,
        ),
        _create_rule(
            orders_id,
            "Non-negative amount",
            "range",
            {
                "column": "amount",
                "value_type": "number",
                "minimum": 0,
                "null_policy": "reject",
            },
        ),
        _create_rule(
            orders_id,
            "Recent order timestamp",
            "freshness",
            {
                "column": "created_at",
                "maximum_age": 100000,
                "unit": "days",
                "null_policy": "reject",
                "future_timestamp_policy": "allow",
                "malformed_value_policy": "reject",
            },
            blocks_record=False,
            severity="info",
        ),
        _create_rule(
            orders_id,
            "Non-negative custom amount",
            "custom",
            {"expression": {"column": "amount", "op": "gte", "value": 0}},
        ),
    }

    customers_csv = (
        b"customer_id,email,created_at\n"
        b"1,valid@example.test,2025-01-01T10:00:00+02:00\n"
        b"2,,2025-01-02T00:00:00Z\n"
        b"3,duplicate@example.test,2025-01-03T00:00:00Z\n"
        b"4,duplicate@example.test,2025-01-04T00:00:00Z\n"
    )
    customer_submission, customers_run = _upload_and_wait(
        customers_id, "customers.csv", customers_csv
    )
    assert customers_run["status"] == "succeeded"
    assert customers_run["datasets"][0]["input_records"] == 4
    assert customers_run["datasets"][0]["clean_records"] == 2
    assert customers_run["datasets"][0]["quarantined_records"] == 2
    assert len(customers_run["datasets"][0]["exclusions"]) == 0

    orders_csv = (
        b"order_id,customer_id,order_date,amount,created_at\n"
        b"10,1,2025-02-01,18.50,2025-02-01T12:00:00Z\n"
        b"11,999,2025-02-02,-5,2025-02-02T12:00:00Z\n"
        b"12,1,2025-02-03,invalid,2025-02-03T12:00:00Z\n"
    )
    orders_submission, orders_run = _upload_and_wait(orders_id, "orders.csv", orders_csv)
    assert orders_run["status"] == "succeeded"
    assert orders_run["datasets"][0]["input_records"] == 3
    assert orders_run["datasets"][0]["clean_records"] == 1
    assert orders_run["datasets"][0]["quarantined_records"] == 2

    code, customers_metrics = _request(
        "GET", f"/api/runs/{customer_submission['run_id']}/metrics"
    )
    assert code == 200
    assert customers_metrics["source_records"] == 4
    assert customers_metrics["target_records"] == 2
    assert customers_metrics["quality_pass_percentage"] == pytest.approx(50.0)
    assert customers_metrics["rule_execution_duration_ms"] >= 0
    assert len(customers_metrics["rules"]) >= 3

    code, orders_metrics = _request(
        "GET", f"/api/runs/{orders_submission['run_id']}/metrics"
    )
    assert code == 200
    assert orders_metrics["total_violations"] >= 2
    assert orders_metrics["violations_by_severity"]["error"] >= 2
    assert orders_metrics["violations_by_rule"]
    assert rule_ids.issubset({item["rule_id"] for item in orders_metrics["rules"]})
    assert any(item["duration_ms"] >= 0 for item in orders_metrics["rules"])

    code, results = _request(
        "GET", f"/api/runs/{orders_submission['run_id']}/results?limit=1"
    )
    assert code == 200
    assert results["total_violations"] >= 2
    assert len(results["violations"]) == 1
    assert len(results["rule_results"]) >= len(rule_ids)

    code, reconciliation = _request(
        "GET", f"/api/runs/{orders_submission['run_id']}/reconciliation"
    )
    assert code == 200
    assert reconciliation["reconciled"] is True
    assert reconciliation["input_records"] == (
        reconciliation["clean_records"]
        + reconciliation["quarantined_records"]
        + reconciliation["explicitly_accounted_records"]
    )

    code, quality = _request(
        "GET", f"/api/datasets/{orders_id}/quality-summary"
    )
    assert code == 200
    assert quality["successful_runs"] == 1
    assert quality["quality_pass_percentage"] == pytest.approx(33.33)
    assert len(quality["quality_trend"]) == 1

    code, history = _request(
        "GET", f"/api/datasets/{orders_id}/history?status=succeeded"
    )
    assert code == 200
    assert history["total"] == 1
    assert history["runs"][0]["published_at"]
    rule_id = next(
        item["rule_id"]
        for item in orders_metrics["rules"]
        if item["rule_type"] == "referential_integrity"
    )
    code, rule_history = _request(
        "GET", f"/api/datasets/{orders_id}/rules/{rule_id}/history"
    )
    assert code == 200
    assert rule_history["total"] == 1
    assert rule_history["history"][0]["configuration"]["rule"]["columns"] == [
        "customer_id"
    ]

    code, overview = _request("GET", "/api/overview")
    assert code == 200
    assert overview["dataset_count"] == 2
    assert overview["run_count"] == 2
    assert overview["succeeded_runs"] == 2
    assert overview["input_records"] == 7
    assert overview["clean_records"] == 3
    assert overview["quarantined_records"] == 4
    assert len(overview["recent_runs"]) == 2

    code, quarantined = _request(
        "GET", f"/api/runs/{orders_submission['run_id']}/quarantine?limit=10"
    )
    assert code == 200
    assert len(quarantined) == 2
    code, quarantined_record = _request(
        "GET",
        f"/api/runs/{orders_submission['run_id']}/quarantine/"
        f"{quarantined[0]['run_record_id']}",
    )
    assert code == 200
    assert quarantined_record["original_payload"]
    assert quarantined_record["violations"] or quarantined_record["processing_errors"]

    connection = connect_database(api_database)
    try:
        normalized_record = connection.execute(
            """
            SELECT record.raw_payload_json, record.transformed_payload_json
            FROM run_records AS record
            JOIN run_datasets AS participant
              ON participant.run_dataset_id = record.run_dataset_id
            WHERE participant.run_id = ? AND record.source_record_id = 'row-2'
              AND record.outcome = 'clean'
            """,
            (customer_submission["run_id"],),
        ).fetchone()
        assert json.loads(normalized_record["raw_payload_json"])["created_at"] == (
            "2025-01-01T10:00:00+02:00"
        )
        assert json.loads(normalized_record["transformed_payload_json"])[
            "created_at"
        ] == "2025-01-01T08:00:00.000000Z"
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        connection.close()


def test_csv_rejections_empty_batch_and_reporting_errors(api_database: Path) -> None:
    dataset_id, _ = _make_dataset(
        "Upload checks",
        [{"name": "id", "type": "integer", "required": True, "nullable": False}],
        ["id"],
    )
    code, path_error = _upload(dataset_id, "../../outside.csv", b"id\n1\n")
    assert code == 422
    assert path_error["error"]["code"] == "INVALID_UPLOAD_FILENAME"
    code, blank_name = _upload(dataset_id, "   ", b"id\n1\n")
    assert code == 422
    assert blank_name["error"]["code"] == "INVALID_UPLOAD_FILENAME"

    code, malformed = _upload(dataset_id, "broken.csv", b'id\n"unclosed\n')
    assert code == 422
    assert malformed["error"]["code"] == "INVALID_CSV"

    code, invalid_columns = _upload(dataset_id, "duplicate.csv", b"id,ID\n1,2\n")
    assert code == 422
    assert invalid_columns["error"]["code"] == "INVALID_CSV"

    code, missing_header = _upload(dataset_id, "empty.csv", b"")
    assert code == 422
    assert missing_header["error"]["code"] == "INVALID_CSV"

    code, submission = _upload(dataset_id, "header-only.csv", b"id\n")
    assert code == 202
    result = _wait_for_run(submission["run_id"])
    assert result["status"] == "succeeded"
    assert result["datasets"][0]["input_records"] == 0
    code, metrics = _request("GET", f"/api/runs/{submission['run_id']}/metrics")
    assert code == 200
    assert metrics["quality_pass_percentage"] == 0
    assert metrics["source_files"] == 1

    for path in (
        "/api/runs/not-a-run/metrics",
        "/api/runs/not-a-run/results",
        "/api/runs/not-a-run/reconciliation",
        "/api/datasets/not-a-dataset/quality-summary",
        "/api/datasets/not-a-dataset/history",
        "/api/datasets/not-a-dataset/rules/not-a-rule/history",
    ):
        code, error = _request("GET", path)
        assert code == 404
        assert error["error"]["code"]


def test_upload_idempotency_hash_and_reporting_pagination(api_database: Path) -> None:
    dataset_id, _ = _make_dataset(
        "Idempotent upload",
        [{"name": "id", "type": "integer", "required": True, "nullable": False}],
        ["id"],
    )
    code, first = _upload(
        dataset_id, "rows.csv", b"id\n1\n", idempotency_key="same-upload"
    )
    assert code == 202
    code, replay = _upload(
        dataset_id, "rows.csv", b"id\n1\n", idempotency_key="same-upload"
    )
    assert code == 200
    assert replay["run_id"] == first["run_id"]
    code, conflict = _upload(
        dataset_id, "rows.csv", b"id\n2\n", idempotency_key="same-upload"
    )
    assert code == 409
    assert conflict["error"]["code"] == "IDEMPOTENCY_KEY_CONFLICT"

    run = _wait_for_run(first["run_id"])
    assert run["status"] == "succeeded"
    code, page = _request("GET", f"/api/runs/{first['run_id']}/results?limit=1&offset=0")
    assert code == 200
    assert page["limit"] == 1
    assert page["offset"] == 0
