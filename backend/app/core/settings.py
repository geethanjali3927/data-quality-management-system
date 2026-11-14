"""Small environment-based settings module."""

import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[3]


@dataclass(frozen=True)
class Settings:
    """Settings required by the project foundation."""

    frontend_dir: Path
    database_path: Path
    log_level: str


def get_settings() -> Settings:
    """Read and validate settings from environment variables."""
    log_level = os.getenv("DQM_LOG_LEVEL", "INFO").upper()
    allowed_log_levels = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
    if log_level not in allowed_log_levels:
        allowed = ", ".join(sorted(allowed_log_levels))
        raise ValueError(f"DQM_LOG_LEVEL must be one of: {allowed}")

    frontend_dir = PROJECT_ROOT / "frontend"
    if not frontend_dir.is_dir():
        raise FileNotFoundError(f"Frontend directory does not exist: {frontend_dir}")

    data_dir = PROJECT_ROOT / "data"
    database_path = Path(
        os.getenv("DQM_DATABASE_PATH", str(data_dir / "dqm.sqlite3"))
    )
    if not database_path.is_absolute():
        database_path = PROJECT_ROOT / database_path
    if not database_path.resolve().is_relative_to(data_dir.resolve()):
        raise ValueError("DQM_DATABASE_PATH must be inside the project data directory")

    return Settings(
        frontend_dir=frontend_dir,
        database_path=database_path,
        log_level=log_level,
    )
