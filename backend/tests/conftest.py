"""Shared test configuration for the backend test suite."""

import sys
from pathlib import Path

import pytest

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))


@pytest.fixture
def database_path(tmp_path: Path) -> Path:
    """Provide an isolated SQLite file for a test."""
    return tmp_path / "test-dqm.sqlite3"
