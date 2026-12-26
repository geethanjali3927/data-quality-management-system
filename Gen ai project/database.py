import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterable, Optional

from config import DATABASE_PATH


@contextmanager
def get_connection():
    DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(DATABASE_PATH)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    try:
        yield connection
    finally:
        connection.close()


SCHEMA = """
CREATE TABLE IF NOT EXISTS documents (
    document_id TEXT PRIMARY KEY,
    filename TEXT NOT NULL,
    stored_filename TEXT NOT NULL,
    document_type TEXT NOT NULL,
    upload_date TEXT NOT NULL,
    file_hash TEXT NOT NULL UNIQUE,
    reference_approved INTEGER NOT NULL DEFAULT 0,
    extraction_status TEXT NOT NULL DEFAULT 'Pending',
    extraction_message TEXT
);
CREATE TABLE IF NOT EXISTS extracted_content (
    content_id TEXT PRIMARY KEY,
    document_id TEXT NOT NULL,
    location_type TEXT,
    location_number INTEGER,
    section_heading TEXT,
    extracted_text TEXT NOT NULL,
    FOREIGN KEY(document_id) REFERENCES documents(document_id)
);
CREATE TABLE IF NOT EXISTS claims (
    claim_id TEXT PRIMARY KEY,
    document_id TEXT NOT NULL,
    original_statement TEXT NOT NULL,
    topic TEXT,
    claim_type TEXT,
    source_location TEXT,
    FOREIGN KEY(document_id) REFERENCES documents(document_id)
);
CREATE TABLE IF NOT EXISTS audits (
    audit_id TEXT PRIMARY KEY,
    created_date TEXT NOT NULL,
    status TEXT NOT NULL,
    documents_analyzed TEXT NOT NULL,
    reference_snapshot TEXT NOT NULL,
    total_claims INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS audit_findings (
    finding_id TEXT PRIMARY KEY,
    audit_id TEXT NOT NULL,
    claim_id TEXT,
    classification TEXT NOT NULL,
    severity TEXT NOT NULL,
    issue_category TEXT,
    explanation TEXT,
    suggested_correction TEXT,
    evidence_references TEXT,
    review_status TEXT NOT NULL DEFAULT 'Unreviewed',
    FOREIGN KEY(audit_id) REFERENCES audits(audit_id),
    FOREIGN KEY(claim_id) REFERENCES claims(claim_id) ON DELETE SET NULL
);
CREATE INDEX IF NOT EXISTS idx_documents_type ON documents(reference_approved);
CREATE INDEX IF NOT EXISTS idx_claims_document ON claims(document_id);
CREATE INDEX IF NOT EXISTS idx_findings_audit ON audit_findings(audit_id);
"""


def initialize_database():
    with get_connection() as connection:
        connection.executescript(SCHEMA)
        connection.commit()


def fetch_all(query: str, parameters: tuple = ()) -> list[sqlite3.Row]:
    with get_connection() as connection:
        return [dict(row) for row in connection.execute(query, parameters).fetchall()]


def execute(query: str, parameters: tuple = ()) -> None:
    with get_connection() as connection:
        connection.execute(query, parameters)
        connection.commit()
