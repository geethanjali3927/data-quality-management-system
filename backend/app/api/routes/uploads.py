"""Safe CSV uploads that enqueue datasets through the standard run service."""

from pathlib import Path, PureWindowsPath

from fastapi import APIRouter, File, Header, HTTPException, Request, Response, UploadFile

from app.ingestion.csv import MAX_CSV_BYTES, CsvInputError, parse_csv_bytes
from app.pipeline.worker import start_worker
from app.schemas.runs import (
    RunCreate,
    RunDatasetInput,
    RunRecordInput,
    RunResponse,
    RunSourceFileInput,
)
from app.services import runs as run_service

router = APIRouter(prefix="/api/datasets", tags=["ingestion"])


@router.post("/{dataset_id}/uploads", response_model=RunResponse, status_code=202)
async def upload_csv(
    request: Request,
    dataset_id: str,
    response: Response,
    file: UploadFile = File(...),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> RunResponse:
    """Parse one bounded CSV and submit its records as a regular pipeline run."""
    filename = file.filename or ""
    if (
        not filename.strip()
        or len(filename) > 255
        or any(ord(character) < 32 for character in filename)
        or filename in {".", ".."}
        or "/" in filename
        or "\\" in filename
        or PureWindowsPath(filename).name != filename
    ):
        raise HTTPException(
            status_code=422,
            detail=("INVALID_UPLOAD_FILENAME", "The uploaded file name is invalid."),
        )

    content = await file.read(MAX_CSV_BYTES + 1)
    await file.close()
    try:
        rows = parse_csv_bytes(content)
        payload = RunCreate(
            datasets=[
                RunDatasetInput(
                    dataset_id=dataset_id,
                    source_files=[
                        RunSourceFileInput(
                            name=Path(filename).name,
                            records=[
                                RunRecordInput(
                                    payload=row.payload,
                                    source_record_id=f"row-{row.row_number}",
                                    row_number=row.row_number,
                                )
                                for row in rows
                            ],
                        )
                    ],
                )
            ]
        )
    except CsvInputError as exc:
        raise HTTPException(
            status_code=422,
            detail=("INVALID_CSV", str(exc)),
        ) from exc

    database_path = _database_path(request)
    try:
        run, should_queue = run_service.submit_run(
            database_path, payload, idempotency_key=idempotency_key
        )
        response.status_code = 202 if should_queue else 200
        if should_queue and run.status == "queued":
            start_worker(database_path).submit(run.run_id)
        return run
    except run_service.IdempotencyConflictError as exc:
        raise HTTPException(
            status_code=409,
            detail=(
                "IDEMPOTENCY_KEY_CONFLICT",
                "Idempotency-Key was already used for a different request.",
            ),
        ) from exc
    except run_service.RunDatasetNotFoundError as exc:
        raise HTTPException(
            status_code=404,
            detail=("DATASET_NOT_FOUND", "Dataset was not found."),
        ) from exc
    except run_service.RunConfigurationError as exc:
        raise HTTPException(
            status_code=422,
            detail=("RUN_CONFIGURATION_INVALID", str(exc)),
        ) from exc
    except ValueError as exc:
        raise HTTPException(
            status_code=422,
            detail=("RUN_REQUEST_INVALID", "Run request is invalid."),
        ) from exc


def _database_path(request: Request) -> Path:
    path = getattr(request.app.state, "database_path", None)
    if path is None:
        from app.core.settings import get_settings

        path = get_settings().database_path
    return Path(path)
