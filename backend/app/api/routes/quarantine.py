"""Read-only quarantine API endpoints."""

from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request, status

from app.services import quarantine as quarantine_service

router = APIRouter(tags=["quarantine"])


def _database_path(request: Request) -> Path:
    path = getattr(request.app.state, "database_path", None)
    if path is None:
        from app.core.settings import get_settings

        path = get_settings().database_path
    return Path(path)


def _raise_not_found(exc: LookupError) -> HTTPException:
    if isinstance(exc, quarantine_service.QuarantinedRecordNotFoundError):
        return HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=("QUARANTINED_RECORD_NOT_FOUND", "Quarantined record was not found."),
        )
    return HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=("RUN_OR_DATASET_NOT_FOUND", "Run or dataset was not found."),
    )


@router.get("/api/runs/{run_id}/quarantine")
def get_run_quarantine(
    request: Request,
    run_id: str,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> list[dict[str, Any]]:
    """List quarantined records for a run."""
    try:
        return quarantine_service.list_run_quarantine(
            _database_path(request), run_id, limit=limit, offset=offset
        )
    except quarantine_service.QuarantineParentNotFoundError as exc:
        raise _raise_not_found(exc) from exc


@router.get("/api/runs/{run_id}/quarantine/{record_id}")
def get_run_quarantine_record(
    request: Request, run_id: str, record_id: str
) -> dict[str, Any]:
    """Retrieve a quarantined record and its complete findings."""
    try:
        return quarantine_service.get_run_quarantined_record(
            _database_path(request), run_id, record_id
        )
    except (
        quarantine_service.QuarantineParentNotFoundError,
        quarantine_service.QuarantinedRecordNotFoundError,
    ) as exc:
        raise _raise_not_found(exc) from exc


@router.get("/api/datasets/{dataset_id}/quarantine")
def get_dataset_quarantine(
    request: Request,
    dataset_id: str,
    run_id: str | None = None,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> list[dict[str, Any]]:
    """List quarantined records for a dataset, optionally filtered by run."""
    try:
        return quarantine_service.list_dataset_quarantine(
            _database_path(request),
            dataset_id,
            run_id=run_id,
            limit=limit,
            offset=offset,
        )
    except quarantine_service.QuarantineParentNotFoundError as exc:
        raise _raise_not_found(exc) from exc
