import streamlit as st

from database import fetch_all, initialize_database

initialize_database()
st.title("Audit History")

audits = fetch_all("SELECT * FROM audits ORDER BY created_date DESC")
if not audits:
    st.info("No audits have been created.")
else:
    history = []
    for audit in audits:
        finding_count = len(fetch_all(
            "SELECT finding_id FROM audit_findings WHERE audit_id=?",
            (audit["audit_id"],),
        ))
        history.append({
            "Audit ID": audit["audit_id"],
            "Created": audit["created_date"],
            "Status": audit["status"],
            "Documents analyzed": audit["documents_analyzed"],
            "Claims checked": audit["total_claims"],
            "Findings": finding_count,
        })
    st.dataframe(history, use_container_width=True)
