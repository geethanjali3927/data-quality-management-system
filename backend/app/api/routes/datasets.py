"""Dataset and immutable schema version API endpoints."""

import logging
import sqlite3
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request, status

from app.schemas.datasets import (
    DatasetCreate,
    DatasetDescriptionUpdate,
    DatasetResponse,
    DatasetSchemaDocument,
    SchemaVersionResponse,
)
from app.services import datasets as dataset_service

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/datasets", tags=["datasets"])


def _database_path(request: Request) -> Path:
    path = getattr(request.app.state, "database_path", None)
    if path is None:
        from app.core.settings import get_settings

        path = get_settings().database_path
    return Path(path)


@router.post(
    "",
    response_model=DatasetResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_dataset(request: Request, payload: DatasetCreate) -> DatasetResponse:
    """Create a dataset identity."""
    try:
        return dataset_service.create_dataset(_database_path(request), payload)
    except dataset_service.DatasetNameConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=("DATASET_NAME_CONFLICT", "A dataset with this name already exists."),
        ) from exc
    except sqlite3.Error:
        logger.exception("Database failure creating dataset")
        raise


@router.get("", response_model=list[DatasetResponse])
def list_datasets(request: Request) -> list[DatasetResponse]:
    """List datasets and their active schema summaries."""
    return dataset_service.list_datasets(_database_path(request))


@router.get("/{dataset_id}", response_model=DatasetResponse)
def get_dataset(request: Request, dataset_id: str) -> DatasetResponse:
    """Retrieve a dataset."""
    try:
        return dataset_service.get_dataset(_database_path(request), dataset_id)
    except dataset_service.DatasetNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=("DATASET_NOT_FOUND", "Dataset was not found."),
        ) from exc


@router.patch("/{dataset_id}", response_model=DatasetResponse)
def update_dataset(
    request: Request,
    dataset_id: str,
    payload: DatasetDescriptionUpdate,
) -> DatasetResponse:
    """Update only a dataset description."""
    try:
        return dataset_service.update_dataset_description(
            _database_path(request), dataset_id, payload
        )
    except dataset_service.DatasetNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=("DATASET_NOT_FOUND", "Dataset was not found."),
        ) from exc


@router.post(
    "/{dataset_id}/schemas",
    response_model=SchemaVersionResponse,
    response_model_exclude_unset=True,
    status_code=status.HTTP_201_CREATED,
)
def create_schema(
    request: Request,
    dataset_id: str,
    payload: DatasetSchemaDocument,
) -> SchemaVersionResponse:
    """Create and automatically activate an immutable schema version."""
    try:
        return dataset_service.create_schema_version(
            _database_path(request), dataset_id, payload
        )
    except dataset_service.DatasetNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=("DATASET_NOT_FOUND", "Dataset was not found."),
        ) from exc
    except dataset_service.SystemRuleActivationConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                "SYSTEM_UNIQUENESS_CONFLICT",
                "An equivalent enabled user uniqueness rule already exists.",
            ),
        ) from exc
    except dataset_service.SchemaActivationConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=("SCHEMA_ACTIVATION_CONFLICT", "Schema activation was rejected."),
        ) from exc


@router.get(
    "/{dataset_id}/schemas",
    response_model=list[SchemaVersionResponse],
    response_model_exclude_unset=True,
)
def list_schemas(request: Request, dataset_id: str) -> list[SchemaVersionResponse]:
    """List immutable schema versions for a dataset."""
    try:
        return dataset_service.list_schema_versions(_database_path(request), dataset_id)
    except dataset_service.DatasetNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=("DATASET_NOT_FOUND", "Dataset was not found."),
        ) from exc


@router.get(
    "/{dataset_id}/schemas/{version}",
    response_model=SchemaVersionResponse,
    response_model_exclude_unset=True,
)
def get_schema(
    request: Request, dataset_id: str, version: int
) -> SchemaVersionResponse:
    """Retrieve a schema version by its dataset-local version number."""
    try:
        return dataset_service.get_schema_version(
            _database_path(request), dataset_id, version
        )
    except dataset_service.DatasetNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=("DATASET_NOT_FOUND", "Dataset was not found."),
        ) from exc
    except dataset_service.SchemaVersionNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=("SCHEMA_VERSION_NOT_FOUND", "Schema version was not found."),
        ) from exc


@router.post(
    "/{dataset_id}/schemas/{version}/activate",
    response_model=SchemaVersionResponse,
    response_model_exclude_unset=True,
)
def activate_schema(
    request: Request, dataset_id: str, version: int
) -> SchemaVersionResponse:
    """Activate an existing historical schema version."""
    try:
        return dataset_service.activate_schema_version(
            _database_path(request), dataset_id, version
        )
    except dataset_service.DatasetNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=("DATASET_NOT_FOUND", "Dataset was not found."),
        ) from exc
    except dataset_service.SchemaVersionNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=("SCHEMA_VERSION_NOT_FOUND", "Schema version was not found."),
        ) from exc
    except dataset_service.SystemRuleActivationConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                "SYSTEM_UNIQUENESS_CONFLICT",
                "An equivalent enabled user uniqueness rule already exists.",
            ),
        ) from exc
    except dataset_service.SchemaActivationConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=("SCHEMA_ACTIVATION_CONFLICT", "Schema activation was rejected."),
        ) from exc
