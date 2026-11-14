"""FastAPI application entry point."""

from contextlib import asynccontextmanager
import logging

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException
from fastapi.staticfiles import StaticFiles

from app.api.routes.datasets import router as datasets_router
from app.api.routes.health import router as health_router
from app.api.routes.quarantine import router as quarantine_router
from app.api.routes.rules import router as rules_router
from app.api.routes.runs import router as runs_router
from app.api.routes.reporting import router as reporting_router
from app.api.routes.uploads import router as uploads_router
from app.core.logging import configure_logging
from app.core.settings import get_settings
from app.database.initialize import initialize_database
from app.pipeline.worker import start_worker

settings = get_settings()


@asynccontextmanager
async def lifespan(application: FastAPI):
    """Configure logging and initialize the local database on startup."""
    configure_logging(settings.log_level)
    application.state.database_path = settings.database_path
    initialize_database(settings.database_path)
    start_worker(settings.database_path)
    yield


app = FastAPI(
    title="Configurable Data Quality Management System",
    version="0.1.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def unexpected_error_middleware(request: Request, call_next):
    """Return sanitized 500 responses without leaking database or runtime errors."""
    try:
        return await call_next(request)
    except Exception as exc:
        logging.getLogger(__name__).error(
            "Unhandled API error",
            exc_info=(type(exc), exc, exc.__traceback__),
        )
        return JSONResponse(
            status_code=500,
            content={
                "error": {
                    "code": "INTERNAL_SERVER_ERROR",
                    "message": "An unexpected error occurred.",
                }
            },
        )


@app.exception_handler(RequestValidationError)
async def request_validation_error_handler(
    _: Request, __: RequestValidationError
) -> JSONResponse:
    """Return request validation errors using the standard API envelope."""
    return JSONResponse(
        status_code=422,
        content={
            "error": {
                "code": "VALIDATION_ERROR",
                "message": "Request data is invalid.",
            }
        },
    )


@app.exception_handler(StarletteHTTPException)
async def http_error_handler(
    _: Request, exc: StarletteHTTPException
) -> JSONResponse:
    """Translate handled HTTP errors to the standard API envelope."""
    if isinstance(exc.detail, tuple) and len(exc.detail) == 2:
        code, message = exc.detail
    elif exc.status_code == 404:
        code, message = "NOT_FOUND", "Resource was not found."
    else:
        code, message = "HTTP_ERROR", "The request could not be completed."
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": {"code": code, "message": message}},
        headers=exc.headers,
    )


@app.exception_handler(Exception)
async def unexpected_error_handler(_: Request, exc: Exception) -> JSONResponse:
    """Log unexpected failures while keeping internal details out of responses."""
    logging.getLogger(__name__).error(
        "Unhandled API error",
        exc_info=(type(exc), exc, exc.__traceback__),
    )
    return JSONResponse(
        status_code=500,
        content={
            "error": {
                "code": "INTERNAL_SERVER_ERROR",
                "message": "An unexpected error occurred.",
            }
        },
    )


app.include_router(datasets_router)
app.include_router(rules_router)
app.include_router(quarantine_router)
app.include_router(runs_router)
app.include_router(reporting_router)
app.include_router(uploads_router)
app.include_router(health_router)
app.mount(
    "/",
    StaticFiles(directory=str(settings.frontend_dir), html=True),
    name="frontend",
)
