"""Service health endpoint."""

from fastapi import APIRouter
from pydantic import BaseModel

router = APIRouter()


class HealthResponse(BaseModel):
    """Public health response."""

    status: str
    service: str


@router.get("/health", response_model=HealthResponse, tags=["health"])
def health_check() -> HealthResponse:
    """Report that the API process is responsive."""
    return HealthResponse(
        status="ok",
        service="configurable-data-quality-management-system",
    )
