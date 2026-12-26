import hashlib
import shutil
import uuid
from pathlib import Path

import streamlit as st

from config import UPLOAD_DIR
from database import fetch_all, get_connection, initialize_database
from document_processor import (
    delete_document,
    extract_document,
    file_hash,
    persist_extracted_content,
    safe_filename,
    validate_upload,
)

initialize_database()
st.title("Upload Learning Documents")

uploaded_files = st.file_uploader(
    "Choose learning materials",
    type=["pdf", "pptx", "docx"],
    accept_multiple_files=True,
)

if st.button("Process learning documents", type="primary"):
    if not uploaded_files:
        st.info("Select one or more documents.")
    for uploaded in uploaded_files or []:
        valid, message = validate_upload(uploaded.name, uploaded.size)
        if not valid:
            st.error(f"{uploaded.name}: {message}")
            continue
        stored_name = safe_filename(uploaded.name)
        destination = UPLOAD_DIR / stored_name
        with destination.open("wb") as stream:
            stream.write(uploaded.getbuffer())
        digest = file_hash(destination)
        existing = fetch_all("SELECT document_id FROM documents WHERE file_hash=?", (digest,))
        if existing:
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
                 __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
                 digest, 0, "Processing", ""),
            )
            connection.commit()
        try:
            segments = extract_document(destination)
            extracted_count = persist_extracted_content(document_id, segments)
            if not extracted_count:
                st.warning(f"{uploaded.name}: no extractable text found.")
            else:
                st.success(f"{uploaded.name}: processed successfully.")
        except Exception as exc:
            with get_connection() as connection:
                connection.execute(
                    "UPDATE documents SET extraction_status='Failed', extraction_message=? WHERE document_id=?",
                    (str(exc), document_id),
                )
                connection.commit()
            st.error(f"{uploaded.name}: {exc}")

st.divider()
st.subheader("Uploaded learning documents")
documents = fetch_all("SELECT * FROM documents WHERE reference_approved=0 ORDER BY upload_date DESC")
if not documents:
    st.info("No learning documents uploaded.")
else:
    st.dataframe(documents, use_container_width=True)
    for document in documents:
        cols = st.columns([5, 2, 1])
        cols[0].write(document["filename"])
        cols[1].write(document["extraction_status"])
        if cols[2].button("Delete", key=f"delete-learning-{document['document_id']}"):
            delete_document(document["document_id"])
            st.rerun()
