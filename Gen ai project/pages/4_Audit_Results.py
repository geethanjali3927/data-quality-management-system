import json

import pandas as pd
import streamlit as st

from database import fetch_all, get_connection, initialize_database

initialize_database()
st.title("Audit Results")

audits = fetch_all("SELECT * FROM audits WHERE status='Completed' ORDER BY created_date DESC")
if not audits:
    st.info("No completed audits yet.")
    st.stop()

audit_labels = {
    audit["audit_id"]: f"{audit['created_date']} — {audit['audit_id'][:8]}"
    for audit in audits
}
audit_id = st.selectbox("Audit", options=list(audit_labels), format_func=lambda value: audit_labels[value])
selected_audit = next(audit for audit in audits if audit["audit_id"] == audit_id)

rows = fetch_all(
    """
    SELECT f.*, c.original_statement, c.source_location, d.filename
    FROM audit_findings f
    LEFT JOIN claims c ON c.claim_id=f.claim_id
    LEFT JOIN documents d ON d.document_id=c.document_id
    WHERE f.audit_id=? ORDER BY f.severity DESC
    """,
    (audit_id,),
)

documents = sorted({row["filename"] or "Deleted document" for row in rows})
categories = sorted({row["issue_category"] or row["classification"] for row in rows})
severities = sorted({row["severity"] for row in rows})
statuses = sorted({row["classification"] for row in rows})

filter_document = st.selectbox("Document", ["All"] + documents)
filter_category = st.selectbox("Issue category", ["All"] + categories)
filter_severity = st.selectbox("Severity", ["All"] + severities)
filter_status = st.selectbox("Verification status", ["All"] + statuses)

if selected_audit["total_claims"] == 0:
    st.warning(
        "This audit completed with zero extracted claims. Check that the learning "
        "document has extracted text, and review the application logs for Gemini "
        "claim-extraction errors before running the audit again."
    )
elif not rows:
    st.success(
        f"Audit completed: {selected_audit['total_claims']} claims checked and no findings were recorded."
    )

filtered = [
    row for row in rows
    if (filter_document == "All" or (row["filename"] or "Deleted document") == filter_document)
    and (filter_category == "All" or (row["issue_category"] or row["classification"]) == filter_category)
    and (filter_severity == "All" or row["severity"] == filter_severity)
    and (filter_status == "All" or row["classification"] == filter_status)
]

table = pd.DataFrame([{
    "Finding": row["finding_id"][:8],
    "Document": row["filename"] or "Deleted document",
    "Category": row["issue_category"] or row["classification"],
    "Severity": row["severity"],
    "Status": row["classification"],
    "Review": row["review_status"],
    "Original claim": row["original_statement"] or "",
} for row in filtered])

st.dataframe(table, use_container_width=True)
if not filtered:
    if selected_audit["total_claims"] > 0 and rows:
        st.info("No findings match the selected filters.")
    st.stop()

finding_options = {row["finding_id"]: row["finding_id"][:8] for row in filtered}
finding_id = st.selectbox("Select finding", options=list(finding_options), format_func=lambda value: finding_options[value])
selected = next(row for row in filtered if row["finding_id"] == finding_id)

st.subheader("Finding details")
detail_left, detail_right = st.columns(2)
with detail_left:
    st.markdown("**Original claim**")
    st.write(selected["original_statement"] or "Unavailable")
    st.markdown("**Detected problem**")
    st.write(selected["issue_category"] or selected["classification"])
    st.markdown("**Explanation**")
    st.write(selected["explanation"] or "No explanation.")
with detail_right:
    st.markdown("**Reference evidence**")
    evidence = []
    try:
        evidence = json.loads(selected["evidence_references"] or "[]")
    except json.JSONDecodeError:
        pass
    if evidence:
        for item in evidence:
            if isinstance(item, dict) and "text" in item:
                st.caption(f"{item.get('filename', 'Reference')} — "
                           f"{item.get('location_type', 'Section')} {item.get('location_number', '')}")
                st.write(item["text"])
            else:
                st.write(item)
    else:
        st.write("No evidence passage available.")
    st.markdown("**Suggested correction**")
    st.write(selected["suggested_correction"] or "No correction generated because evidence is insufficient.")
    st.markdown("**Source location**")
    st.write(f"{selected['filename'] or 'Deleted document'} — {selected['source_location'] or 'Unknown'}")

new_status = st.radio(
    "Review status",
    ["Unreviewed", "Reviewed", "Dismissed"],
    index=["Unreviewed", "Reviewed", "Dismissed"].index(selected["review_status"])
    if selected["review_status"] in {"Unreviewed", "Reviewed", "Dismissed"} else 0,
    horizontal=True,
)
if st.button("Save review status"):
    with get_connection() as connection:
        connection.execute(
            "UPDATE audit_findings SET review_status=? WHERE finding_id=?",
            (new_status, finding_id),
        )
        connection.commit()
    st.success("Review status saved.")
    st.rerun()
