"""Paginated reporting endpoints backed by immutable run results."""

from pathlib import Path
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request, status

from app.services import reporting as reporting_service

router = APIRouter(prefix="/api", tags=["reporting"])
RunStatus = Literal["queued", "running", "succeeded", "failed", "cancelled"]


@router.get("/overview")
def get_overview(request: Request) -> dict[str, object]:
    return reporting_service.get_overview(_database_path(request))


@router.get("/runs/{run_id}/metrics")
def get_run_metrics(request: Request, run_id: str) -> dict[str, object]:
    try:
        return reporting_service.get_run_metrics(_database_path(request), run_id)
    except reporting_service.ReportNotFoundError as exc:
        raise _not_found("RUN_NOT_FOUND", "Pipeline run was not found.") from exc


@router.get("/runs/{run_id}/results")
def get_run_results(
    request: Request,
    run_id: str,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> dict[str, object]:
    try:
        return reporting_service.get_run_results(
            _database_path(request), run_id, limit=limit, offset=offset
        )
    except reporting_service.ReportNotFoundError as exc:
        raise _not_found("RUN_NOT_FOUND", "Pipeline run was not found.") from exc


@router.get("/runs/{run_id}/reconciliation")
def get_run_reconciliation(request: Request, run_id: str) -> dict[str, object]:
    try:
        return reporting_service.get_run_reconciliation(_database_path(request), run_id)
    except reporting_service.ReportNotFoundError as exc:
        raise _not_found("RUN_NOT_FOUND", "Pipeline run was not found.") from exc


@router.get("/datasets/{dataset_id}/quality-summary")
def get_dataset_quality_summary(
    request: Request, dataset_id: str
) -> dict[str, object]:
    try:
        return reporting_service.get_dataset_quality_summary(
            _database_path(request), dataset_id
        )
    except reporting_service.ReportNotFoundError as exc:
        raise _not_found("DATASET_NOT_FOUND", "Dataset was not found.") from exc


@router.get("/datasets/{dataset_id}/history")
def get_dataset_history(
    request: Request,
    dataset_id: str,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    run_status: RunStatus | None = Query(default=None, alias="status"),
) -> dict[str, object]:
    try:
        return reporting_service.get_dataset_history(
            _database_path(request),
            dataset_id,
            limit=limit,
            offset=offset,
            run_status=run_status,
        )
    except reporting_service.ReportNotFoundError as exc:
        raise _not_found("DATASET_NOT_FOUND", "Dataset was not found.") from exc


@router.get("/datasets/{dataset_id}/rules/{rule_id}/history")
def get_dataset_rule_history(
    request: Request,
    dataset_id: str,
    rule_id: str,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> dict[str, object]:
    try:
        return reporting_service.get_dataset_rule_history(
            _database_path(request),
            dataset_id,
            rule_id,
            limit=limit,
            offset=offset,
        )
    except reporting_service.ReportNotFoundError as exc:
        raise _not_found("RULE_OR_DATASET_NOT_FOUND", "Rule or dataset was not found.") from exc


def _database_path(request: Request) -> Path:
    path = getattr(request.app.state, "database_path", None)
    if path is None:
        from app.core.settings import get_settings

        path = get_settings().database_path
    return Path(path)


def _not_found(code: str, message: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=(code, message),
    )
