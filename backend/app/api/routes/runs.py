"""Pipeline run submission, status, cancellation, and history endpoints."""

from pathlib import Path

from fastapi import APIRouter, Header, HTTPException, Query, Request, Response, status

from app.pipeline.worker import start_worker
from app.schemas.runs import RunCreate, RunResponse
from app.services import runs as run_service

router = APIRouter(prefix="/api/runs", tags=["runs"])


def _database_path(request: Request) -> Path:
    path = getattr(request.app.state, "database_path", None)
    if path is None:
        from app.core.settings import get_settings

        path = get_settings().database_path
    return Path(path)


@router.post("", response_model=RunResponse, status_code=status.HTTP_202_ACCEPTED)
def create_run(
    request: Request,
    payload: RunCreate,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> RunResponse:
    """Persist a run request and queue it for the single background worker."""
    database_path = _database_path(request)
    try:
        run, should_queue = run_service.submit_run(
            database_path, payload, idempotency_key=idempotency_key
        )
        response.status_code = (
            status.HTTP_202_ACCEPTED if should_queue else status.HTTP_200_OK
        )
        if should_queue and run.status == "queued":
            start_worker(database_path).submit(run.run_id)
        return run
    except run_service.IdempotencyConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                "IDEMPOTENCY_KEY_CONFLICT",
                "Idempotency-Key was already used for a different request.",
            ),
        ) from exc
    except run_service.RunDatasetNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=("DATASET_NOT_FOUND", "A participating dataset was not found."),
        ) from exc
    except run_service.RunConfigurationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=("RUN_CONFIGURATION_INVALID", str(exc)),
        ) from exc
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=("RUN_REQUEST_INVALID", str(exc)),
        ) from exc


@router.get("", response_model=list[RunResponse])
def list_runs(
    request: Request,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> list[RunResponse]:
    """List persistent runs newest first."""
    return run_service.list_runs(_database_path(request), limit=limit, offset=offset)


@router.get("/{run_id}", response_model=RunResponse)
def get_run(request: Request, run_id: str) -> RunResponse:
    """Retrieve a run and per-dataset progress."""
    try:
        return run_service.get_run(_database_path(request), run_id)
    except run_service.RunNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=("RUN_NOT_FOUND", "Pipeline run was not found."),
        ) from exc


@router.post("/{run_id}/cancel", response_model=RunResponse)
def cancel_run(request: Request, run_id: str) -> RunResponse:
    """Cancel a queued or currently executing run."""
    try:
        return run_service.cancel_run(_database_path(request), run_id)
    except run_service.RunNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=("RUN_NOT_FOUND", "Pipeline run was not found."),
        ) from exc
    except run_service.RunStateConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=("RUN_NOT_CANCELLABLE", "The pipeline run is already terminal."),
        ) from exc


@router.get("/{run_id}/status", response_model=RunResponse)
def get_run_status(request: Request, run_id: str) -> RunResponse:
    """Poll persistent run status and progress."""
    return get_run(request, run_id)
