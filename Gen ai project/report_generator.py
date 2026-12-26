import json
from datetime import datetime, timezone

import pandas as pd

from database import fetch_all, initialize_database


def findings_for_audit(audit_id: str) -> tuple[pd.DataFrame, dict]:
    initialize_database()
    audit_rows = fetch_all("SELECT * FROM audits WHERE audit_id=?", (audit_id,))
    if not audit_rows:
        return pd.DataFrame(), {}
    audit = audit_rows[0]
    findings = fetch_all(
        """
        SELECT f.*, c.original_statement, c.source_location, d.filename
        FROM audit_findings f
        LEFT JOIN claims c ON c.claim_id=f.claim_id
        LEFT JOIN documents d ON d.document_id=c.document_id
        WHERE f.audit_id=? ORDER BY f.severity DESC
        """,
        (audit_id,),
    )
    rows = []
    for finding in findings:
        rows.append({
            "Audit ID": audit_id,
            "Audit date": audit["created_date"],
            "Document": finding.get("filename") or "Deleted document",
            "Source location": finding.get("source_location") or "",
            "Issue category": finding["issue_category"] or finding["classification"],
            "Severity": finding["severity"],
            "Classification": finding["classification"],
            "Original claim": finding.get("original_statement") or "",
            "Explanation": finding["explanation"] or "",
            "Suggested correction": finding["suggested_correction"] or "",
            "Evidence references": finding["evidence_references"] or "[]",
            "Review status": finding["review_status"],
        })
    frame = pd.DataFrame(rows)
    payload = {
        "audit_id": audit_id,
        "audit_date": audit["created_date"],
        "documents_analyzed": audit["documents_analyzed"],
        "reference_snapshot": audit["reference_snapshot"],
        "total_claims": audit["total_claims"],
        "identified_issues": rows,
    }
    return frame, payload


def to_csv(audit_id: str) -> str:
    frame, _ = findings_for_audit(audit_id)
    return frame.to_csv(index=False)


def to_json(audit_id: str) -> str:
    _, payload = findings_for_audit(audit_id)
    return json.dumps(payload, indent=2, ensure_ascii=False)
