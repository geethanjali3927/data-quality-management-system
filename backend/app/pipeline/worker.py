"""Single-process, single-worker execution for persisted pipeline runs."""

from __future__ import annotations

from dataclasses import dataclass, field
import json
import logging
from pathlib import Path
import queue
import threading
import uuid
from datetime import datetime, timezone
from typing import Any

from app.database.connection import connect_database, transaction
from app.database.records import finalize_record
from app.database.publication import publish_run_in_transaction
from app.reconciliation.service import reconcile_run_dataset
from app.schemas.datasets import DatasetSchemaDocument
from app.services.runs import mark_run_failed, recover_interrupted_runs, start_attempt
from app.quarantine.classification import RecordOutcome
from app.transformation.records import TransformationIssue, transform_record
from app.validation.engine import (
    RecordCandidate,
    RuleEvaluationStats,
    RuleSnapshot,
    ViolationDraft,
    evaluate_dataset_rules,
)

logger = logging.getLogger(__name__)
_workers_lock = threading.Lock()
_workers: dict[str, "RunWorker"] = {}


class RunCancelled(Exception):
    """Raised when a cancellation request wins before finalization."""


@dataclass(frozen=True)
class SourceRecord:
    run_record_id: str
    source_record_id: str
    source_file_id: str
    row_number: int | None
    raw_payload: dict[str, Any]


@dataclass
class RecordWork:
    source: SourceRecord
    transformed_payload: dict[str, Any]
    transformation_issues: tuple[TransformationIssue, ...]
    violations: list[ViolationDraft]
    outcome: RecordOutcome = "clean"


@dataclass
class RuleResultSnapshot:
    rule: RuleSnapshot
    reference_run_dataset_id: str | None
    reference_run_id: str | None
    reference_mode: str | None


@dataclass
class DatasetPlan:
    run_dataset_id: str
    dataset_id: str
    schema_version_id: str
    schema: DatasetSchemaDocument
    started_at: str
    records: list[SourceRecord]
    rules: list[RuleResultSnapshot]
    rule_stats: dict[str, RuleEvaluationStats] = field(default_factory=dict)


class RunWorker:
    """Durable queue consumer that executes one run at a time."""

    def __init__(self, database_path: str | Path) -> None:
        self.database_path = Path(database_path).resolve()
        self.worker_id = str(uuid.uuid4())
        self._queue: queue.Queue[str] = queue.Queue()
        self._thread = threading.Thread(
            target=self._consume,
            name=f"dqm-run-worker-{self.worker_id[:8]}",
            daemon=True,
        )

    def start(self) -> None:
        """Recover abandoned runs, then start the single execution thread."""
        for run_id in recover_interrupted_runs(self.database_path):
            self._queue.put(run_id)
        self._thread.start()

    def submit(self, run_id: str) -> None:
        """Enqueue a run; duplicate queue entries are harmlessly claim-checked."""
        self._queue.put(run_id)

    def _consume(self) -> None:
        while True:
            run_id = self._queue.get()
            try:
                self._process(run_id)
            except Exception:
                logger.exception("Unexpected pipeline worker failure for run %s", run_id)
            finally:
                self._queue.task_done()

    def _process(self, run_id: str) -> None:
        attempt_id = start_attempt(
            self.database_path, run_id, worker_id=self.worker_id
        )
        if attempt_id is None:
            return
        try:
            plans = _load_run_plans(self.database_path, run_id)
            work = self._compute_run(run_id, plans)
            _finalize_run(
                self.database_path,
                run_id=run_id,
                attempt_id=attempt_id,
                plans=plans,
                work=work,
            )
        except RunCancelled:
            logger.info("Pipeline run %s was cancelled before finalization", run_id)
        except Exception:
            logger.exception("Pipeline run %s failed", run_id)
            mark_run_failed(self.database_path, run_id, attempt_id)

    def _compute_run(
        self, run_id: str, plans: list[DatasetPlan]
    ) -> dict[str, list[RecordWork]]:
        plan_by_dataset = {plan.dataset_id: plan for plan in plans}
        transformed_by_dataset: dict[str, list[RecordWork]] = {}
        for plan in plans:
            records: list[RecordWork] = []
            for index, source in enumerate(plan.records, start=1):
                transformed = transform_record(source.raw_payload, plan.schema)
                records.append(
                    RecordWork(
                        source=source,
                        transformed_payload=transformed.payload,
                        transformation_issues=transformed.issues,
                        violations=[],
                    )
                )
                _persist_progress(
                    self.database_path,
                    run_id=run_id,
                    run_dataset_id=plan.run_dataset_id,
                    processed_records=index,
                )
            transformed_by_dataset[plan.dataset_id] = records

        completed: dict[str, list[RecordWork]] = {}
        for dataset_id in _dependency_order(plan_by_dataset):
            plan = plan_by_dataset[dataset_id]
            candidates = [
                RecordCandidate(item.source.run_record_id, item.transformed_payload)
                for item in transformed_by_dataset[dataset_id]
            ]
            reference_payloads: dict[str, list[dict[str, Any]]] = {}
            for rule_snapshot in plan.rules:
                rule = rule_snapshot.rule
                reference_id = rule.reference_dataset_id
                if reference_id is None:
                    continue
                if reference_id in completed:
                    reference_payloads[reference_id] = [
                        item.transformed_payload
                        for item in completed[reference_id]
                        if item.outcome == "clean"
                    ]
                elif reference_id in plan_by_dataset:
                    raise ValueError(
                        "A same-run referential dependency was evaluated out of order."
                    )
                elif rule_snapshot.reference_run_dataset_id is not None:
                    reference_payloads[reference_id] = _load_published_reference(
                        self.database_path, rule_snapshot.reference_run_dataset_id
                    )
                else:
                    raise ValueError("A referential-integrity reference snapshot is missing.")

            evaluation = evaluate_dataset_rules(
                schema=plan.schema,
                records=candidates,
                rules=[item.rule for item in plan.rules],
                reference_records=reference_payloads,
                started_at=plan.started_at,
            )
            plan.rule_stats = evaluation.stats_by_rule
            for item in transformed_by_dataset[dataset_id]:
                item.violations = evaluation.violations_by_record[item.source.run_record_id]
                blocking = any(
                    violation.blocks_record for violation in item.violations
                )
                item.outcome = (
                    "quarantined"
                    if item.transformation_issues or blocking
                    else "clean"
                )
            completed[dataset_id] = transformed_by_dataset[dataset_id]

        return completed


def start_worker(database_path: str | Path) -> RunWorker:
    """Return the one worker for a database and recover its queued work once."""
    resolved_path = str(Path(database_path).resolve())
    with _workers_lock:
        worker = _workers.get(resolved_path)
        if worker is None:
            worker = RunWorker(resolved_path)
            _workers[resolved_path] = worker
            worker.start()
        return worker


def _load_run_plans(database_path: str | Path, run_id: str) -> list[DatasetPlan]:
    connection = connect_database(database_path)
    try:
        datasets = connection.execute(
            """
            SELECT run_dataset.run_dataset_id, run_dataset.dataset_id,
                   run_dataset.schema_version_id, run_dataset.started_at,
                   schema.schema_json
            FROM run_datasets AS run_dataset
            JOIN dataset_schema_versions AS schema
              ON schema.schema_version_id = run_dataset.schema_version_id
             AND schema.dataset_id = run_dataset.dataset_id
            WHERE run_dataset.run_id = ?
            ORDER BY run_dataset.dataset_id
            """,
            (run_id,),
        ).fetchall()
        plans: list[DatasetPlan] = []
        for dataset in datasets:
            if dataset["started_at"] is None:
                raise ValueError("A running dataset must have a persisted started_at value.")
            records = [
                SourceRecord(
                    run_record_id=row["run_record_id"],
                    source_record_id=row["source_record_id"],
                    source_file_id=row["source_file_id"],
                    row_number=row["source_row_number"],
                    raw_payload=json.loads(row["raw_payload_json"]),
                )
                for row in connection.execute(
                    """
                    SELECT run_record_id, source_record_id, source_file_id,
                           source_row_number, raw_payload_json
                    FROM run_records
                    WHERE run_dataset_id = ?
                    ORDER BY source_file_id, source_row_number, run_record_id
                    """,
                    (dataset["run_dataset_id"],),
                ).fetchall()
            ]
            rules: list[RuleResultSnapshot] = []
            rows = connection.execute(
                """
                SELECT result.reference_run_dataset_id, result.reference_run_id,
                       result.reference_mode, version.rule_version_id,
                       version.configuration_json, version.severity,
                       version.blocks_record, version.reference_dataset_id,
                       rule.rule_type
                FROM run_rule_results AS result
                JOIN rule_versions AS version
                  ON version.rule_version_id = result.rule_version_id
                 AND version.dataset_id = result.dataset_id
                JOIN validation_rules AS rule
                  ON rule.rule_id = version.rule_id
                WHERE result.run_dataset_id = ?
                ORDER BY result.rule_version_id
                """,
                (dataset["run_dataset_id"],),
            ).fetchall()
            for row in rows:
                envelope = json.loads(row["configuration_json"])
                configuration = (
                    envelope["rule"]
                    if isinstance(envelope, dict) and "rule" in envelope
                    else envelope
                )
                if not isinstance(configuration, dict):
                    raise ValueError("Stored rule configuration is not an object.")
                rules.append(
                    RuleResultSnapshot(
                        rule=RuleSnapshot(
                            rule_version_id=row["rule_version_id"],
                            rule_type=row["rule_type"],
                            configuration=configuration,
                            severity=row["severity"],
                            blocks_record=bool(row["blocks_record"]),
                            reference_dataset_id=row["reference_dataset_id"],
                        ),
                        reference_run_dataset_id=row["reference_run_dataset_id"],
                        reference_run_id=row["reference_run_id"],
                        reference_mode=row["reference_mode"],
                    )
                )
            plans.append(
                DatasetPlan(
                    run_dataset_id=dataset["run_dataset_id"],
                    dataset_id=dataset["dataset_id"],
                    schema_version_id=dataset["schema_version_id"],
                    schema=DatasetSchemaDocument.model_validate_json(
                        dataset["schema_json"]
                    ),
                    started_at=dataset["started_at"],
                    records=records,
                    rules=rules,
                )
            )
        return plans
    finally:
        connection.close()


def _dependency_order(plans: dict[str, DatasetPlan]) -> list[str]:
    dependencies: dict[str, set[str]] = {
        dataset_id: {
            rule.rule.reference_dataset_id
            for rule in plan.rules
            if rule.rule.rule_type == "referential_integrity"
            and rule.rule.reference_dataset_id in plans
        }
        for dataset_id, plan in plans.items()
    }
    ordered: list[str] = []
    ready = sorted(
        dataset_id for dataset_id, refs in dependencies.items() if not refs
    )
    while ready:
        dataset_id = ready.pop(0)
        ordered.append(dataset_id)
        for other_id in sorted(dependencies):
            if dataset_id in dependencies[other_id]:
                dependencies[other_id].remove(dataset_id)
                if not dependencies[other_id] and other_id not in ordered and other_id not in ready:
                    ready.append(other_id)
                    ready.sort()
    if len(ordered) != len(plans):
        raise ValueError("Same-run referential-integrity dependencies contain a cycle.")
    return ordered


def _load_published_reference(
    database_path: str | Path, run_dataset_id: str
) -> list[dict[str, Any]]:
    connection = connect_database(database_path)
    try:
        return [
            json.loads(row["transformed_payload_json"])
            for row in connection.execute(
                """
                SELECT transformed_payload_json
                FROM run_records
                WHERE run_dataset_id = ? AND outcome = 'clean'
                ORDER BY source_file_id, source_row_number, run_record_id
                """,
                (run_dataset_id,),
            ).fetchall()
            if row["transformed_payload_json"] is not None
        ]
    finally:
        connection.close()


def _persist_progress(
    database_path: str | Path,
    *,
    run_id: str,
    run_dataset_id: str,
    processed_records: int,
) -> None:
    connection = connect_database(database_path)
    try:
        with transaction(connection):
            run = connection.execute(
                "SELECT status FROM pipeline_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if run is None or run["status"] != "running":
                raise RunCancelled(run_id)
            connection.execute(
                """
                UPDATE run_datasets SET progress_records = ?
                WHERE run_dataset_id = ? AND status = 'running'
                """,
                (processed_records, run_dataset_id),
            )
    finally:
        connection.close()


def _finalize_run(
    database_path: str | Path,
    *,
    run_id: str,
    attempt_id: str,
    plans: list[DatasetPlan],
    work: dict[str, list[RecordWork]],
) -> None:
    connection = connect_database(database_path)
    timestamp = _utc_timestamp()
    try:
        with transaction(connection):
            run = connection.execute(
                "SELECT status FROM pipeline_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if run is None or run["status"] != "running":
                raise RunCancelled(run_id)

            total_blocking = 0
            total_nonblocking = 0
            for plan in plans:
                records = work[plan.dataset_id]
                for item in records:
                    for issue in item.transformation_issues:
                        connection.execute(
                            """
                            INSERT INTO record_processing_errors
                                (processing_error_id, run_record_id, field_name,
                                 error_code, message, created_at)
                            VALUES (?, ?, ?, ?, ?, ?)
                            """,
                            (
                                str(uuid.uuid4()),
                                item.source.run_record_id,
                                issue.field_name,
                                issue.error_code,
                                issue.message,
                                timestamp,
                            ),
                        )
                    for violation in item.violations:
                        connection.execute(
                            """
                            INSERT INTO record_violations
                                (violation_id, run_record_id, run_dataset_id,
                                 dataset_id, rule_version_id, violation_key,
                                 severity, blocks_record, error_code, field_name,
                                 message, created_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                str(uuid.uuid4()),
                                item.source.run_record_id,
                                plan.run_dataset_id,
                                plan.dataset_id,
                                violation.rule_version_id,
                                violation.violation_key,
                                violation.severity,
                                int(violation.blocks_record),
                                violation.error_code,
                                violation.field_name,
                                violation.message,
                                timestamp,
                            ),
                        )
                        if violation.blocks_record:
                            total_blocking += 1
                        else:
                            total_nonblocking += 1

                    if item.outcome == "quarantined":
                        connection.execute(
                            """
                            INSERT INTO quarantine_record_payloads
                                (run_record_id, transformed_payload_json, created_at)
                            VALUES (?, ?, ?)
                            """,
                            (
                                item.source.run_record_id,
                                _canonical_json(item.transformed_payload),
                                timestamp,
                            ),
                        )
                    finalize_record(
                        connection,
                        run_record_id=item.source.run_record_id,
                        outcome=item.outcome,
                        transformed_payload_json=(
                            _canonical_json(item.transformed_payload)
                            if item.outcome == "clean"
                            else None
                        ),
                    )

                _update_rule_result_counts(connection, plan, records)
                warning_count = sum(
                    1
                    for item in records
                    for violation in item.violations
                    if violation.severity in {"info", "warning"}
                )
                connection.execute(
                    "UPDATE run_datasets SET warning_count = ? WHERE run_dataset_id = ?",
                    (warning_count, plan.run_dataset_id),
                )
                reconciliation = reconcile_run_dataset(
                    connection, run_dataset_id=plan.run_dataset_id
                )
                _insert_metrics(
                    connection,
                    plan,
                    reconciliation,
                    records,
                    timestamp,
                )
                connection.execute(
                    """
                    UPDATE run_datasets
                    SET status = 'succeeded', ended_at = ?, error_code = NULL
                    WHERE run_dataset_id = ? AND status = 'running'
                    """,
                    (timestamp, plan.run_dataset_id),
                )

            connection.execute(
                """
                UPDATE run_attempts
                SET status = 'succeeded', ended_at = ?, lease_expires_at = NULL,
                    error_code = NULL
                WHERE attempt_id = ? AND status = 'running'
                """,
                (timestamp, attempt_id),
            )
            connection.execute(
                """
                UPDATE pipeline_runs
                SET status = 'succeeded', ended_at = ?, error_code = NULL
                WHERE run_id = ? AND status = 'running'
                """,
                (timestamp, run_id),
            )
            publish_run_in_transaction(connection, run_id=run_id, published_at=timestamp)
    finally:
        connection.close()


def _update_rule_result_counts(
    connection: sqlite3.Connection,
    plan: DatasetPlan,
    records: list[RecordWork],
) -> None:
    for snapshot in plan.rules:
        failed = 0
        warning = 0
        for item in records:
            own_violations = [
                violation
                for violation in item.violations
                if violation.rule_version_id == snapshot.rule.rule_version_id
            ]
            if own_violations:
                failed += 1
                warning += sum(
                    1
                    for violation in own_violations
                    if violation.severity in {"info", "warning"}
                )
        stats = plan.rule_stats.get(snapshot.rule.rule_version_id)
        connection.execute(
            """
            UPDATE run_rule_results
            SET evaluated_count = ?, passed_count = ?, failed_count = ?,
                warning_count = ?, duration_ms = ?
            WHERE run_dataset_id = ? AND rule_version_id = ?
            """,
            (
                len(records),
                len(records) - failed,
                failed,
                warning,
                stats.duration_ms if stats is not None else 0.0,
                plan.run_dataset_id,
                snapshot.rule.rule_version_id,
            ),
        )


def _insert_metrics(
    connection: sqlite3.Connection,
    plan: DatasetPlan,
    reconciliation: dict[str, int],
    records: list[RecordWork],
    recorded_at: str,
) -> None:
    metric_values = dict(reconciliation)
    metric_values["blocking_violations"] = sum(
        1
        for item in records
        for violation in item.violations
        if violation.blocks_record
    )
    metric_values["non_blocking_violations"] = sum(
        1
        for item in records
        for violation in item.violations
        if not violation.blocks_record
    )
    metric_values["total_violations"] = (
        metric_values["blocking_violations"]
        + metric_values["non_blocking_violations"]
    )
    metric_values["source_files"] = connection.execute(
        "SELECT COUNT(*) FROM source_files WHERE run_dataset_id = ?",
        (plan.run_dataset_id,),
    ).fetchone()[0]
    metric_values["target_records"] = reconciliation["clean_records"]
    for metric_name, metric_value in metric_values.items():
        connection.execute(
            """
            INSERT INTO run_metrics
                (metric_id, run_dataset_id, dataset_id, metric_name,
                 metric_value, recorded_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                str(uuid.uuid4()),
                plan.run_dataset_id,
                plan.dataset_id,
                metric_name,
                float(metric_value),
                recorded_at,
            ),
        )


def _canonical_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )
