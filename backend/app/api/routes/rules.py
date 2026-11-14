"""User-managed validation rule API endpoints."""

from pathlib import Path

from fastapi import APIRouter, HTTPException, Request, status

from app.schemas.rules import (
    RuleDescriptionUpdate,
    RuleIdentityCreate,
    RuleResponse,
    RuleVersionCreate,
    RuleVersionResponse,
)
from app.services import rules as rule_service

router = APIRouter(tags=["rules"])


def _database_path(request: Request) -> Path:
    path = getattr(request.app.state, "database_path", None)
    if path is None:
        from app.core.settings import get_settings

        path = get_settings().database_path
    return Path(path)


@router.post(
    "/api/datasets/{dataset_id}/rules",
    response_model=RuleResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_rule(
    request: Request, dataset_id: str, payload: RuleIdentityCreate
) -> RuleResponse:
    """Create a user-managed rule identity."""
    try:
        return rule_service.create_rule(_database_path(request), dataset_id, payload)
    except rule_service.DatasetNotFoundError as exc:
        raise _not_found("DATASET_NOT_FOUND", "Dataset was not found.") from exc
    except rule_service.RuleNameConflictError as exc:
        raise _conflict("RULE_NAME_CONFLICT", "A rule with this name already exists.") from exc


@router.get(
    "/api/datasets/{dataset_id}/rules",
    response_model=list[RuleResponse],
)
def list_rules(request: Request, dataset_id: str) -> list[RuleResponse]:
    """List dataset validation rules."""
    try:
        return rule_service.list_rules(_database_path(request), dataset_id)
    except rule_service.DatasetNotFoundError as exc:
        raise _not_found("DATASET_NOT_FOUND", "Dataset was not found.") from exc


@router.get("/api/rules/{rule_id}", response_model=RuleResponse)
def get_rule(request: Request, rule_id: str) -> RuleResponse:
    """Retrieve a rule identity."""
    try:
        return rule_service.get_rule(_database_path(request), rule_id)
    except rule_service.RuleNotFoundError as exc:
        raise _not_found("RULE_NOT_FOUND", "Rule was not found.") from exc


@router.patch("/api/rules/{rule_id}", response_model=RuleResponse)
def update_rule(
    request: Request, rule_id: str, payload: RuleDescriptionUpdate
) -> RuleResponse:
    """Update a user-managed rule description."""
    try:
        return rule_service.update_rule_description(
            _database_path(request), rule_id, payload
        )
    except rule_service.RuleNotFoundError as exc:
        raise _not_found("RULE_NOT_FOUND", "Rule was not found.") from exc
    except rule_service.SystemManagedRuleError as exc:
        raise _conflict(
            "SYSTEM_MANAGED_RULE",
            "System-managed rules cannot be modified through the user API.",
        ) from exc


@router.post(
    "/api/rules/{rule_id}/versions",
    response_model=RuleVersionResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_rule_version(
    request: Request, rule_id: str, payload: RuleVersionCreate
) -> RuleVersionResponse:
    """Validate, create, and activate a new immutable rule version."""
    try:
        return rule_service.create_rule_version(
            _database_path(request), rule_id, payload
        )
    except rule_service.RuleNotFoundError as exc:
        raise _not_found("RULE_NOT_FOUND", "Rule was not found.") from exc
    except rule_service.DatasetNotFoundError as exc:
        raise _not_found(
            "REFERENCE_DATASET_NOT_FOUND", "Referenced dataset was not found."
        ) from exc
    except rule_service.ActiveSchemaRequiredError as exc:
        raise _conflict(
            "ACTIVE_SCHEMA_REQUIRED",
            "An active schema is required before creating this rule version.",
        ) from exc
    except rule_service.RuleConfigurationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=("INVALID_RULE_CONFIGURATION", "Rule configuration is invalid."),
        ) from exc
    except rule_service.RuleVersionConflictError as exc:
        raise _conflict(
            "SYSTEM_UNIQUENESS_CONFLICT",
            "An equivalent enabled system uniqueness rule already exists.",
        ) from exc
    except rule_service.SystemManagedRuleError as exc:
        raise _conflict(
            "SYSTEM_MANAGED_RULE",
            "System-managed rule versions cannot be modified through the user API.",
        ) from exc


@router.get(
    "/api/rules/{rule_id}/versions",
    response_model=list[RuleVersionResponse],
)
def list_rule_versions(
    request: Request, rule_id: str
) -> list[RuleVersionResponse]:
    """List immutable versions for a rule."""
    try:
        return rule_service.list_rule_versions(_database_path(request), rule_id)
    except rule_service.RuleNotFoundError as exc:
        raise _not_found("RULE_NOT_FOUND", "Rule was not found.") from exc


@router.get(
    "/api/rules/{rule_id}/versions/{version}",
    response_model=RuleVersionResponse,
)
def get_rule_version(
    request: Request, rule_id: str, version: int
) -> RuleVersionResponse:
    """Retrieve a historical rule version."""
    try:
        return rule_service.get_rule_version(
            _database_path(request), rule_id, version
        )
    except rule_service.RuleNotFoundError as exc:
        raise _not_found("RULE_NOT_FOUND", "Rule was not found.") from exc
    except rule_service.RuleVersionNotFoundError as exc:
        raise _not_found(
            "RULE_VERSION_NOT_FOUND", "Rule version was not found."
        ) from exc


@router.post(
    "/api/rules/{rule_id}/versions/{version}/activate",
    response_model=RuleVersionResponse,
)
def activate_rule_version(
    request: Request, rule_id: str, version: int
) -> RuleVersionResponse:
    """Activate an existing immutable version."""
    try:
        return rule_service.activate_rule_version(
            _database_path(request), rule_id, version
        )
    except rule_service.RuleNotFoundError as exc:
        raise _not_found("RULE_NOT_FOUND", "Rule was not found.") from exc
    except rule_service.RuleVersionNotFoundError as exc:
        raise _not_found(
            "RULE_VERSION_NOT_FOUND", "Rule version was not found."
        ) from exc
    except rule_service.RuleVersionConflictError as exc:
        raise _conflict(
            "SYSTEM_UNIQUENESS_CONFLICT",
            "An equivalent enabled system uniqueness rule already exists.",
        ) from exc
    except rule_service.SystemManagedRuleError as exc:
        raise _conflict(
            "SYSTEM_MANAGED_RULE",
            "System-managed rule versions cannot be modified through the user API.",
        ) from exc


def _not_found(code: str, message: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=(code, message),
    )


def _conflict(code: str, message: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail=(code, message),
    )
