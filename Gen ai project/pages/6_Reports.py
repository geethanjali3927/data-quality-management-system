import streamlit as st

from database import fetch_all, initialize_database
from report_generator import to_csv, to_json

initialize_database()
st.title("Reports")

audits = fetch_all("SELECT * FROM audits ORDER BY created_date DESC")
if not audits:
    st.info("Complete an audit before downloading reports.")
    st.stop()

audit_labels = {
    audit["audit_id"]: f"{audit['created_date']} — {audit['status']} — {audit['audit_id'][:8]}"
    for audit in audits
}
audit_id = st.selectbox("Audit", options=list(audit_labels), format_func=lambda value: audit_labels[value])

csv_data = to_csv(audit_id)
json_data = to_json(audit_id)

st.download_button(
    "Download CSV report",
    data=csv_data,
    file_name=f"audit_{audit_id[:8]}.csv",
    mime="text/csv",
)
st.download_button(
    "Download JSON report",
    data=json_data,
    file_name=f"audit_{audit_id[:8]}.json",
    mime="application/json",
)
