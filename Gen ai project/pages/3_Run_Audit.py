import streamlit as st

from audit_engine import run_audit
from config import GEMINI_API_KEY, RETRIEVAL_THRESHOLD
from database import fetch_all, initialize_database

initialize_database()
st.title("Run AI Audit")

learning_documents = fetch_all(
    "SELECT * FROM documents WHERE reference_approved=0 AND extraction_status='Extracted'"
)
reference_documents = fetch_all(
    "SELECT * FROM documents WHERE reference_approved=1"
)

st.metric("Approved references", len(reference_documents))
st.metric(
    "References with extracted text",
    sum(document["extraction_status"] == "Extracted" for document in reference_documents),
)
st.metric("Learning documents ready", len(learning_documents))
st.caption(f"Retrieval similarity threshold: {RETRIEVAL_THRESHOLD}")

if not GEMINI_API_KEY:
    st.error("GEMINI_API_KEY is not configured. Copy .env.example to .env and add your key.")

selected = []
for document in learning_documents:
    if st.checkbox(document["filename"], key=f"select-{document['document_id']}"):
        selected.append(document["document_id"])

if st.button("Start evidence-grounded audit", type="primary", disabled=not GEMINI_API_KEY):
    if not selected:
        st.warning("Select at least one learning document.")
    elif not reference_documents:
        st.warning("Please upload and approve at least one reference document.")
    else:
        with st.spinner("Extracting claims, retrieving evidence, and checking consistency..."):
            try:
                audit_id = run_audit(selected)
                st.success("Audit completed.")
                st.session_state["last_audit_id"] = audit_id
                st.code(audit_id)
            except Exception as exc:
                st.error(str(exc))
