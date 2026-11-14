"""Tests for application settings boundaries."""

import pytest

from app.core.settings import PROJECT_ROOT, get_settings


def test_database_defaults_to_project_data_directory(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DQM_DATABASE_PATH", raising=False)

    settings = get_settings()

    assert settings.database_path == PROJECT_ROOT / "data" / "dqm.sqlite3"


def test_database_path_cannot_escape_project_data_directory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DQM_DATABASE_PATH", str(PROJECT_ROOT / "backend" / "unsafe.sqlite3"))

    with pytest.raises(ValueError, match="inside the project data directory"):
        get_settings()


def test_database_path_can_be_configured_inside_data_directory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configured_path = PROJECT_ROOT / "data" / "alternate.sqlite3"
    monkeypatch.setenv("DQM_DATABASE_PATH", str(configured_path))

    assert get_settings().database_path == configured_path
