"""SQLite connection and transaction helpers."""

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Generator

DEFAULT_TIMEOUT_SECONDS = 10.0
ALLOWED_TRANSACTION_MODES = {"DEFERRED", "IMMEDIATE", "EXCLUSIVE"}


def connect_database(
    database_path: str | Path,
    *,
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
) -> sqlite3.Connection:
    """Open a configured SQLite connection with foreign keys enabled."""
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be greater than zero")

    path_text = str(database_path)
    if path_text != ":memory:" and not path_text.startswith("file:"):
        Path(path_text).parent.mkdir(parents=True, exist_ok=True)

    connection = sqlite3.connect(
        path_text,
        timeout=timeout_seconds,
        isolation_level=None,
        uri=path_text.startswith("file:"),
    )
    try:
        connection.row_factory = sqlite3.Row
        connection.execute(f"PRAGMA busy_timeout = {int(timeout_seconds * 1000)}")
        connection.execute("PRAGMA foreign_keys = ON")
        connection.create_function("dqm_publication_active", 0, lambda: 0)
        foreign_keys_enabled = connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0]
        if foreign_keys_enabled != 1:
            raise sqlite3.DatabaseError("SQLite foreign-key enforcement is disabled")
    except Exception:
        connection.close()
        raise

    return connection


@contextmanager
def transaction(
    connection: sqlite3.Connection,
    *,
    mode: str = "IMMEDIATE",
) -> Generator[sqlite3.Connection, None, None]:
    """Run database operations in an explicit transaction with rollback."""
    normalized_mode = mode.upper()
    if normalized_mode not in ALLOWED_TRANSACTION_MODES:
        raise ValueError(f"Unsupported transaction mode: {mode}")
    if connection.in_transaction:
        raise sqlite3.ProgrammingError("Nested transactions are not supported")

    connection.execute(f"BEGIN {normalized_mode}")
    try:
        yield connection
        connection.commit()
    except BaseException:
        if connection.in_transaction:
            connection.rollback()
        raise
