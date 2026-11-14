"""API and worker tests for transformation, quarantine, and orchestration."""

import asyncio
import json
import threading
import time
from typing import Any
from urllib.parse import urlsplit

import pytest

from app.database.connection import connect_database
from app.database.initialize import initialize_database
from app.main import app


@pytest.fixture
def api_database(database_path):
    initialize_database(database_path)
    app.state.database_path = database_path
    return database_path


async def _request_asgi(
    method: str,
    url: str,
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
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

    request_headers = [(b"host", b"testserver"), (b"accept", b"application/json")]
    if body is not None:
        request_headers.append((b"content-type", b"application/json"))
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
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any] | list[Any]]:
    return asyncio.run(_request_asgi(method, url, body, headers))


def _dataset(
    name: str,
    columns: list[dict[str, Any]],
    *,
    primary_key: list[str] | None = None,
) -> str:
    status_code, dataset = _request(
        "POST", "/api/datasets", {"name": name, "description": None}
    )
    assert status_code == 201
    assert isinstance(dataset, dict)
    status_code, schema = _request(
        "POST",
        f"/api/datasets/{dataset['dataset_id']}/schemas",
        {
            "format_version": 1,
            "columns": columns,
            "primary_key": primary_key or [],
            "business_keys": [],
        },
    )
    assert status_code == 201
    return dataset["dataset_id"]


def _create_rule(
    dataset_id: str,
    *,
    name: str,
    rule_type: str,
    configuration: dict[str, Any],
    reference_dataset_id: str | None = None,
    blocks_record: bool = True,
    severity: str = "error",
) -> str:
    status_code, rule = _request(
        "POST",
        f"/api/datasets/{dataset_id}/rules",
        {"name": name, "rule_type": rule_type},
    )
    assert status_code == 201
    status_code, version = _request(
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
    assert status_code == 201
    return rule["rule_id"]


def _run_body(
    *datasets: tuple[str, str, list[dict[str, Any]]],
) -> dict[str, Any]:
    return {
        "datasets": [
            {
                "dataset_id": dataset_id,
                "source_files": [
                    {
                        "name": file_name,
                        "records": [
                            {"payload": record} for record in records
                        ],
                    }
                ],
            }
            for dataset_id, file_name, records in datasets
        ]
    }


def _wait_for_terminal(run_id: str, *, timeout: float = 5) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status_code, response = _request("GET", f"/api/runs/{run_id}/status")
        assert status_code == 200
        assert isinstance(response, dict)
        if response["status"] in {"succeeded", "failed", "cancelled"}:
            return response
        time.sleep(0.01)
    raise AssertionError(f"run {run_id} did not reach a terminal state")


def test_run_transforms_records_reconciles_and_exposes_quarantine(api_database) -> None:
    dataset_id = _dataset(
        "Run defaults",
        [
            {"name": "id", "type": "integer", "required": True, "nullable": False},
            {"name": "email", "type": "string"},
            {"name": "age", "type": "integer", "default": 20},
        ],
        primary_key=["id"],
    )
    _create_rule(
        dataset_id,
        name="Email present",
        rule_type="completeness",
        configuration={"columns": ["email"], "treat_null_as_missing": True},
    )

    status_code, created = _request(
        "POST",
        "/api/runs",
        _run_body(
            (
                dataset_id,
                "customers.json",
                [{"id": "1", "email": "one@example.test"}, {"id": 2, "email": None}],
            )
        ),
        {"Idempotency-Key": "run-defaults-1"},
    )
    assert status_code == 202
    assert isinstance(created, dict)
    run = _wait_for_terminal(created["run_id"])
    assert run["status"] == "succeeded"
    assert run["total_records"] == 2
    assert run["processed_records"] == 2
    assert run["progress_percent"] == 100
    assert run["datasets"][0]["input_records"] == 2
    assert run["datasets"][0]["clean_records"] == 1
    assert run["datasets"][0]["quarantined_records"] == 1
    assert run["datasets"][0]["reconciled"] is True
    status_code, fetched_run = _request(
        "GET", f"/api/runs/{created['run_id']}"
    )
    assert status_code == 200
    assert fetched_run["run_id"] == created["run_id"]
    status_code, listed_runs = _request("GET", "/api/runs?limit=10&offset=0")
    assert status_code == 200
    assert any(item["run_id"] == created["run_id"] for item in listed_runs)
    status_code, missing_run = _request("GET", "/api/runs/not-a-run")
    assert status_code == 404
    assert missing_run["error"]["code"] == "RUN_NOT_FOUND"

    status_code, quarantine = _request(
        "GET", f"/api/runs/{created['run_id']}/quarantine"
    )
    assert status_code == 200
    assert isinstance(quarantine, list)
    assert len(quarantine) == 1
    quarantined = quarantine[0]
    assert quarantined["original_payload"] == {"id": 2, "email": None}
    assert quarantined["transformed_payload"] == {
        "id": 2,
        "email": None,
        "age": 20,
    }
    assert quarantined["violations"][0]["blocks_record"] == 1
    assert quarantined["source_file_name"] == "customers.json"
    assert quarantined["source_row_number"] == 2

    status_code, detail = _request(
        "GET",
        f"/api/runs/{created['run_id']}/quarantine/{quarantined['run_record_id']}",
    )
    assert status_code == 200
    assert detail["run_record_id"] == quarantined["run_record_id"]
    status_code, by_dataset = _request(
        "GET", f"/api/datasets/{dataset_id}/quarantine?run_id={created['run_id']}"
    )
    assert status_code == 200
    assert len(by_dataset) == 1

    connection = connect_database(api_database)
    try:
        reconciliation = connection.execute(
            """
            SELECT input_records, clean_records, quarantined_records,
                   explicitly_accounted_records, exclusions_json
            FROM run_dataset_reconciliations
            WHERE run_dataset_id = ?
            """,
            (run["datasets"][0]["run_dataset_id"],),
        ).fetchone()
        assert tuple(reconciliation[:4]) == (2, 1, 1, 0)
        assert json.loads(reconciliation["exclusions_json"]) == []
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        connection.close()


def test_invalid_transform_is_quarantined_with_original_payload(api_database) -> None:
    dataset_id = _dataset(
        "Invalid conversion",
        [
            {"name": "id", "type": "integer", "required": True, "nullable": False},
            {"name": "count", "type": "integer"},
        ],
        primary_key=["id"],
    )
    status_code, created = _request(
        "POST",
        "/api/runs",
        _run_body((dataset_id, "input.json", [{"id": 1, "count": "1.5"}])),
    )
    assert status_code == 202
    run = _wait_for_terminal(created["run_id"])
    assert run["status"] == "succeeded"
    assert run["datasets"][0]["quarantined_records"] == 1
    status_code, records = _request(
        "GET", f"/api/runs/{created['run_id']}/quarantine"
    )
    assert status_code == 200
    assert records[0]["original_payload"] == {"id": 1, "count": "1.5"}
    assert records[0]["processing_errors"][0]["error_code"] == "INVALID_VALUE"


def test_quarantine_preserves_every_applicable_violation(api_database) -> None:
    dataset_id = _dataset(
        "Multiple findings",
        [
            {"name": "id", "type": "integer", "required": True, "nullable": False},
            {"name": "email", "type": "string"},
            {"name": "name", "type": "string"},
            {"name": "quantity", "type": "integer"},
        ],
        primary_key=["id"],
    )
    _create_rule(
        dataset_id,
        name="Fields required",
        rule_type="completeness",
        configuration={
            "columns": ["email", "name"],
            "treat_null_as_missing": True,
        },
    )
    _create_rule(
        dataset_id,
        name="Quantity in range",
        rule_type="range",
        configuration={
            "column": "quantity",
            "value_type": "integer",
            "minimum": 1,
            "null_policy": "reject",
        },
    )

    status_code, created = _request(
        "POST",
        "/api/runs",
        _run_body((dataset_id, "input.json", [{"id": 1, "quantity": 0}])),
    )
    assert status_code == 202
    assert _wait_for_terminal(created["run_id"])["status"] == "succeeded"
    status_code, records = _request(
        "GET", f"/api/runs/{created['run_id']}/quarantine"
    )
    assert status_code == 200
    codes = {violation["error_code"] for violation in records[0]["violations"]}
    assert codes == {
        "COMPLETENESS_VIOLATION",
        "RANGE_VIOLATION",
    }
    assert len(records[0]["violations"]) == 3


def test_nonblocking_warning_does_not_quarantine(api_database) -> None:
    dataset_id = _dataset(
        "Nonblocking warning",
        [
            {"name": "id", "type": "integer", "required": True, "nullable": False},
            {"name": "email", "type": "string"},
        ],
        primary_key=["id"],
    )
    _create_rule(
        dataset_id,
        name="Email advised",
        rule_type="completeness",
        configuration={"columns": ["email"], "treat_null_as_missing": True},
        severity="warning",
        blocks_record=False,
    )
    status_code, created = _request(
        "POST",
        "/api/runs",
        _run_body((dataset_id, "input.json", [{"id": 1, "email": None}])),
    )
    assert status_code == 202
    run = _wait_for_terminal(created["run_id"])
    assert run["status"] == "succeeded"
    assert run["datasets"][0]["clean_records"] == 1
    assert run["datasets"][0]["quarantined_records"] == 0
    status_code, quarantine = _request(
        "GET", f"/api/runs/{created['run_id']}/quarantine"
    )
    assert status_code == 200
    assert quarantine == []
    connection = connect_database(api_database)
    try:
        assert connection.execute(
            "SELECT warning_count FROM run_datasets WHERE run_dataset_id = ?",
            (run["datasets"][0]["run_dataset_id"],),
        ).fetchone()[0] == 1
    finally:
        connection.close()


def test_run_idempotency_replay_and_conflicting_hash(api_database) -> None:
    dataset_id = _dataset(
        "Idempotent",
        [{"name": "id", "type": "integer", "required": True, "nullable": False}],
        primary_key=["id"],
    )
    body = _run_body((dataset_id, "input.json", [{"id": 1}]))
    status_code, first = _request(
        "POST", "/api/runs", body, {"Idempotency-Key": "same-request"}
    )
    assert status_code == 202
    completed = _wait_for_terminal(first["run_id"])
    assert completed["status"] == "succeeded"

    status_code, replay = _request(
        "POST", "/api/runs", body, {"Idempotency-Key": "same-request"}
    )
    assert status_code == 200
    assert replay["run_id"] == first["run_id"]

    status_code, conflict = _request(
        "POST",
        "/api/runs",
        _run_body((dataset_id, "input.json", [{"id": 2}])),
        {"Idempotency-Key": "same-request"},
    )
    assert status_code == 409
    assert conflict["error"]["code"] == "IDEMPOTENCY_KEY_CONFLICT"


def test_same_run_referential_dependency_uses_reference_dataset(api_database) -> None:
    parent_id = _dataset(
        "Reference parents",
        [{"name": "id", "type": "integer", "required": True, "nullable": False}],
        primary_key=["id"],
    )
    child_id = _dataset(
        "Reference children",
        [
            {"name": "id", "type": "integer", "required": True, "nullable": False},
            {"name": "parent", "type": "integer"},
        ],
        primary_key=["id"],
    )
    _create_rule(
        child_id,
        name="Parent exists",
        rule_type="referential_integrity",
        configuration={
            "columns": ["parent"],
            "reference_columns": ["id"],
            "null_policy": "reject",
        },
        reference_dataset_id=parent_id,
    )
    status_code, created = _request(
        "POST",
        "/api/runs",
        _run_body(
            (
                child_id,
                "children.json",
                [{"id": 4, "parent": 9}, {"id": 5, "parent": 99}],
            ),
            (parent_id, "parents.json", [{"id": 9}]),
        ),
    )
    assert status_code == 202
    run = _wait_for_terminal(created["run_id"])
    assert run["status"] == "succeeded"
    child_run = next(item for item in run["datasets"] if item["dataset_id"] == child_id)
    parent_run = next(item for item in run["datasets"] if item["dataset_id"] == parent_id)
    assert child_run["clean_records"] == 1
    assert child_run["quarantined_records"] == 1
    assert parent_run["clean_records"] == 1
    connection = connect_database(api_database)
    try:
        references = connection.execute(
            """
            SELECT reference_mode, reference_run_id
            FROM run_rule_results
            WHERE run_id = ? AND reference_dataset_id = ?
            """,
            (created["run_id"], parent_id),
        ).fetchone()
        assert tuple(references) == ("same_run", created["run_id"])
        publications = connection.execute(
            "SELECT COUNT(*) FROM publication_history WHERE run_id = ?",
            (created["run_id"],),
        ).fetchone()[0]
        assert publications == 2
    finally:
        connection.close()


def test_published_snapshot_referential_dependency(api_database) -> None:
    parent_id = _dataset(
        "Published parents",
        [{"name": "id", "type": "integer", "required": True, "nullable": False}],
        primary_key=["id"],
    )
    status_code, parent_run = _request(
        "POST",
        "/api/runs",
        _run_body((parent_id, "parents.json", [{"id": 13}])),
    )
    assert status_code == 202
    assert _wait_for_terminal(parent_run["run_id"])["status"] == "succeeded"

    child_id = _dataset(
        "Published children",
        [
            {"name": "id", "type": "integer", "required": True, "nullable": False},
            {"name": "parent_id", "type": "integer"},
        ],
        primary_key=["id"],
    )
    _create_rule(
        child_id,
        name="Published parent exists",
        rule_type="referential_integrity",
        configuration={
            "columns": ["parent_id"],
            "reference_columns": ["id"],
            "null_policy": "reject",
        },
        reference_dataset_id=parent_id,
    )
    status_code, child_run = _request(
        "POST",
        "/api/runs",
        _run_body((child_id, "children.json", [{"id": 1, "parent_id": 13}])),
    )
    assert status_code == 202
    assert _wait_for_terminal(child_run["run_id"])["status"] == "succeeded"
    connection = connect_database(api_database)
    try:
        reference = connection.execute(
            """
            SELECT reference_mode, reference_run_id
            FROM run_rule_results
            WHERE run_id = ? AND reference_dataset_id = ?
            """,
            (child_run["run_id"], parent_id),
        ).fetchone()
        assert tuple(reference) == ("published_snapshot", parent_run["run_id"])
    finally:
        connection.close()


def test_missing_dataset_is_404_and_missing_schema_is_422(api_database) -> None:
    status_code, missing = _request(
        "POST",
        "/api/runs",
        {"datasets": [{"dataset_id": "missing", "source_files": [{"name": "x", "records": []}]}]},
    )
    assert status_code == 404
    assert missing["error"]["code"] == "DATASET_NOT_FOUND"

    status_code, dataset = _request(
        "POST", "/api/datasets", {"name": "No schema", "description": None}
    )
    assert status_code == 201
    status_code, invalid = _request(
        "POST",
        "/api/runs",
        _run_body((dataset["dataset_id"], "empty.json", [])),
    )
    assert status_code == 422
    assert invalid["error"]["code"] == "RUN_CONFIGURATION_INVALID"


def test_queued_run_can_be_cancelled(api_database) -> None:
    from app.schemas.runs import RunCreate
    from app.services.runs import submit_run

    dataset_id = _dataset(
        "Queued cancellation",
        [{"name": "id", "type": "integer", "required": True, "nullable": False}],
        primary_key=["id"],
    )
    request = RunCreate.model_validate(
        _run_body((dataset_id, "input.json", [{"id": 1}]))
    )
    queued, _ = submit_run(
        api_database, request, idempotency_key="cancel-before-worker"
    )

    status_code, cancelled = _request(
        "POST", f"/api/runs/{queued.run_id}/cancel"
    )
    assert status_code == 200
    assert cancelled["status"] == "cancelled"
    assert _request("GET", f"/api/runs/{queued.run_id}/status")[1]["status"] == "cancelled"


def test_running_run_can_be_cancelled_before_finalization(
    api_database, monkeypatch: pytest.MonkeyPatch
) -> None:
    import app.pipeline.worker as worker_module

    dataset_id = _dataset(
        "Running cancellation",
        [{"name": "id", "type": "integer", "required": True, "nullable": False}],
        primary_key=["id"],
    )
    entered_validation = threading.Event()
    release_validation = threading.Event()
    original_evaluate = worker_module.evaluate_dataset_rules

    def wait_during_validation(*args, **kwargs):
        entered_validation.set()
        assert release_validation.wait(3)
        return original_evaluate(*args, **kwargs)

    monkeypatch.setattr(worker_module, "evaluate_dataset_rules", wait_during_validation)
    status_code, created = _request(
        "POST",
        "/api/runs",
        _run_body((dataset_id, "input.json", [{"id": 1}])),
    )
    assert status_code == 202
    try:
        assert entered_validation.wait(3)
        status_code, cancelled = _request(
            "POST", f"/api/runs/{created['run_id']}/cancel"
        )
        assert status_code == 200
        assert cancelled["status"] == "cancelled"
    finally:
        release_validation.set()
    assert _wait_for_terminal(created["run_id"])["status"] == "cancelled"


def test_interrupted_run_is_recovered_and_safely_retried(api_database) -> None:
    from app.schemas.runs import RunCreate
    from app.services.runs import recover_interrupted_runs, start_attempt, submit_run

    dataset_id = _dataset(
        "Interrupted recovery",
        [{"name": "id", "type": "integer", "required": True, "nullable": False}],
        primary_key=["id"],
    )
    body = _run_body((dataset_id, "input.json", [{"id": 1}]))
    request = RunCreate.model_validate(body)
    run, _ = submit_run(
        api_database, request, idempotency_key="interrupted-run"
    )
    attempt_id = start_attempt(api_database, run.run_id, worker_id="test-worker")
    assert attempt_id is not None
    assert recover_interrupted_runs(api_database) == [run.run_id]

    status_code, retried = _request(
        "POST",
        "/api/runs",
        body,
        {"Idempotency-Key": "interrupted-run"},
    )
    assert status_code == 202
    completed = _wait_for_terminal(retried["run_id"])
    assert completed["status"] == "succeeded"
    assert completed["retry_count"] == 1
    connection = connect_database(api_database)
    try:
        assert connection.execute(
            "SELECT status FROM run_attempts WHERE attempt_id = ?", (attempt_id,)
        ).fetchone()[0] == "interrupted"
        assert connection.execute(
            "SELECT COUNT(*) FROM run_attempts WHERE run_id = ? AND status = 'succeeded'",
            (run.run_id,),
        ).fetchone()[0] == 1
    finally:
        connection.close()


def test_explicitly_accounted_records_are_persisted_in_reconciliation(api_database) -> None:
    from app.database.connection import transaction
    from app.reconciliation.service import reconcile_run_dataset
    from app.schemas.runs import RunCreate
    from app.services.runs import start_attempt, submit_run

    dataset_id = _dataset(
        "Excluded row accounting",
        [{"name": "id", "type": "integer", "required": True, "nullable": False}],
        primary_key=["id"],
    )
    request = RunCreate.model_validate(
        _run_body((dataset_id, "input.json", []))
    )
    run, _ = submit_run(
        api_database, request, idempotency_key="explicitly-accounted"
    )
    assert start_attempt(api_database, run.run_id, worker_id="reconcile-test")
    connection = connect_database(api_database)
    try:
        with transaction(connection):
            counts = reconcile_run_dataset(
                connection,
                run_dataset_id=run.datasets[0].run_dataset_id,
                exclusions=[
                    {
                        "source_record_id": "blank-row-1",
                        "reason": "Empty source line; no record payload was present.",
                    }
                ],
            )
        assert counts == {
            "input_records": 1,
            "clean_records": 0,
            "quarantined_records": 0,
            "explicitly_accounted_records": 1,
        }
        persisted = connection.execute(
            """
            SELECT input_records, explicitly_accounted_records, exclusions_json
            FROM run_dataset_reconciliations WHERE run_dataset_id = ?
            """,
            (run.datasets[0].run_dataset_id,),
        ).fetchone()
        assert persisted["input_records"] == 1
        assert persisted["explicitly_accounted_records"] == 1
        assert json.loads(persisted["exclusions_json"])[0]["source_record_id"] == "blank-row-1"
        from app.services.runs import get_run

        assert get_run(api_database, run.run_id).datasets[0].exclusions[0].reason.startswith(
            "Empty source line"
        )
    finally:
        connection.close()


def test_publication_failure_rolls_back_all_run_results(api_database) -> None:
    first_dataset_id = _dataset(
        "Atomic publication first",
        [{"name": "id", "type": "integer", "required": True, "nullable": False}],
        primary_key=["id"],
    )
    second_dataset_id = _dataset(
        "Atomic publication second",
        [{"name": "id", "type": "integer", "required": True, "nullable": False}],
        primary_key=["id"],
    )
    connection = connect_database(api_database)
    try:
        connection.execute(
            """
            CREATE TRIGGER injected_publication_failure
            AFTER INSERT ON publication_history
            WHEN (SELECT COUNT(*) FROM publication_history WHERE run_id = NEW.run_id) = 2
            BEGIN
                SELECT RAISE(ABORT, 'injected publication failure');
            END
            """
        )
    finally:
        connection.close()

    status_code, created = _request(
        "POST",
        "/api/runs",
        _run_body(
            (first_dataset_id, "first.json", [{"id": 1}]),
            (second_dataset_id, "second.json", [{"id": 2}]),
        ),
    )
    assert status_code == 202
    run = _wait_for_terminal(created["run_id"])
    assert run["status"] == "failed"

    connection = connect_database(api_database)
    try:
        assert connection.execute(
            "SELECT COUNT(*) FROM dataset_publications WHERE dataset_id IN (?, ?)",
            (first_dataset_id, second_dataset_id),
        ).fetchone()[0] == 0
        assert connection.execute(
            """
            SELECT COUNT(*) FROM run_records AS record
            JOIN run_datasets AS run_dataset
              ON run_dataset.run_dataset_id = record.run_dataset_id
            WHERE run_dataset.run_id = ? AND record.outcome <> 'staged'
            """,
            (created["run_id"],),
        ).fetchone()[0] == 0
        assert connection.execute(
            "SELECT COUNT(*) FROM run_dataset_reconciliations WHERE run_dataset_id IN (?, ?)",
            (
                run["datasets"][0]["run_dataset_id"],
                run["datasets"][1]["run_dataset_id"],
            ),
        ).fetchone()[0] == 0
        connection.execute("DROP TRIGGER injected_publication_failure")
    finally:
        connection.close()

    status_code, retried = _request(
        "POST",
        "/api/runs",
        _run_body(
            (first_dataset_id, "first.json", [{"id": 1}]),
            (second_dataset_id, "second.json", [{"id": 2}]),
        ),
        {"Idempotency-Key": "retry-key"},
    )
    assert status_code == 202
    assert _wait_for_terminal(retried["run_id"])["status"] == "succeeded"


def test_failed_run_can_be_retried_with_same_idempotency_key(api_database) -> None:
    dataset_id = _dataset(
        "Retry same key",
        [
            {"name": "id", "type": "integer", "required": True, "nullable": False},
            {"name": "value", "type": "string"},
        ],
        primary_key=["id"],
    )
    _create_rule(
        dataset_id,
        name="Value required",
        rule_type="completeness",
        configuration={"columns": ["value"], "treat_null_as_missing": True},
    )
    body = _run_body((dataset_id, "input.json", [{"id": 1, "value": None}]))
    connection = connect_database(api_database)
    try:
        connection.execute(
            """
            CREATE TRIGGER injected_violation_failure
            BEFORE INSERT ON record_violations
            BEGIN
                SELECT RAISE(ABORT, 'injected validation failure');
            END
            """
        )
    finally:
        connection.close()
    status_code, first = _request(
        "POST", "/api/runs", body, {"Idempotency-Key": "retry-same-key"}
    )
    assert status_code == 202
    assert _wait_for_terminal(first["run_id"])["status"] == "failed"

    connection = connect_database(api_database)
    try:
        connection.execute("DROP TRIGGER injected_violation_failure")
    finally:
        connection.close()
    status_code, retried = _request(
        "POST", "/api/runs", body, {"Idempotency-Key": "retry-same-key"}
    )
    assert status_code == 202
    assert retried["run_id"] == first["run_id"]
    result = _wait_for_terminal(retried["run_id"])
    assert result["status"] == "succeeded"
    assert result["retry_count"] == 1
