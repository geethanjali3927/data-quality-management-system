import uuid
from datetime import datetime, timezone

import streamlit as st

from config import REFERENCE_DIR
from database import fetch_all, get_connection, initialize_database
from document_processor import (
    delete_document,
    extract_document,
    file_hash,
    persist_extracted_content,
    reextract_document,
    safe_filename,
    validate_upload,
)

initialize_database()
st.title("Approved Reference Knowledge Base")

st.caption("Only approved reference documents are used as authoritative evidence.")
uploaded_files = st.file_uploader(
    "Upload approved reference documents",
    type=["pdf", "pptx", "docx"],
    accept_multiple_files=True,
)

if st.button("Add approved references", type="primary"):
    for uploaded in uploaded_files or []:
        valid, message = validate_upload(uploaded.name, uploaded.size)
        if not valid:
            st.error(f"{uploaded.name}: {message}")
            continue
        stored_name = safe_filename(uploaded.name)
        destination = REFERENCE_DIR / stored_name
        with destination.open("wb") as stream:
            stream.write(uploaded.getbuffer())
        digest = file_hash(destination)
        if fetch_all("SELECT document_id FROM documents WHERE file_hash=?", (digest,)):
            destination.unlink(missing_ok=True)
            st.warning(f"{uploaded.name}: duplicate document ignored.")
            continue
        document_id = uuid.uuid4().hex
        with get_connection() as connection:
            connection.execute(
                "INSERT INTO documents(document_id,filename,stored_filename,document_type,"
                "upload_date,file_hash,reference_approved,extraction_status,extraction_message)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (document_id, uploaded.name, stored_name, destination.suffix.lower().lstrip("."),
                 datetime.now(timezone.utc).isoformat(), digest, 1, "Processing", ""),
            )
            connection.commit()
        try:
            segments = extract_document(destination)
            extracted_count = persist_extracted_content(document_id, segments)
            if not extracted_count:
                st.warning(f"{uploaded.name}: no extractable text found.")
            else:
                st.success(f"{uploaded.name}: approved reference added.")
        except Exception as exc:
            with get_connection() as connection:
                connection.execute(
                    "UPDATE documents SET extraction_status='Failed', extraction_message=? WHERE document_id=?",
                    (str(exc), document_id),
                )
                connection.commit()
            st.error(f"{uploaded.name}: {exc}")

st.divider()
documents = fetch_all("SELECT * FROM documents WHERE reference_approved=1 ORDER BY upload_date DESC")
if not documents:
    st.info("No approved references uploaded.")
else:
    for document in documents:
        content_rows = fetch_all(
            "SELECT COUNT(*) AS segment_count FROM extracted_content WHERE document_id=?",
            (document["document_id"],),
        )
        segment_count = content_rows[0]["segment_count"]
        cols = st.columns([4, 2, 1, 1])
        cols[0].write(document["filename"])
        cols[1].write(f"{document['extraction_status']} — {segment_count} segments")
        if segment_count == 0 and cols[2].button(
            "Re-extract", key=f"reextract-reference-{document['document_id']}"
        ):
            try:
                extracted_count = reextract_document(document["document_id"])
                if extracted_count:
                    st.success(f"Restored {extracted_count} extracted segments.")
                else:
                    st.warning("No extractable text found in this reference document.")
                st.rerun()
            except Exception as exc:
                st.error(f"Could not re-extract {document['filename']}: {exc}")
        if cols[3].button("Delete", key=f"delete-reference-{document['document_id']}"):
            delete_document(document["document_id"])
            st.rerun()
