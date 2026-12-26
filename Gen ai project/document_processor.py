import hashlib
import re
import uuid
from pathlib import Path

import fitz
from docx import Document
from pptx import Presentation

from config import ALLOWED_EXTENSIONS, MAX_UPLOAD_MB, REFERENCE_DIR, UPLOAD_DIR
from database import fetch_all, get_connection


class DocumentProcessingError(Exception):
    pass


def validate_upload(filename: str, size_bytes: int) -> tuple[bool, str]:
    suffix = Path(filename).suffix.lower()
    if suffix not in ALLOWED_EXTENSIONS:
        return False, "Unsupported file type. Upload PDF, PPTX, or DOCX."
    if size_bytes <= 0:
        return False, "The uploaded file is empty."
    if size_bytes > MAX_UPLOAD_MB * 1024 * 1024:
        return False, f"File exceeds the {MAX_UPLOAD_MB} MB limit."
    if not re.fullmatch(r"[A-Za-z0-9._ ()\[\]-]+", Path(filename).name):
        return False, "Filename contains unsupported characters."
    return True, "Valid"


def safe_filename(filename: str) -> str:
    name = re.sub(r"[^\w.\- ()]", "_", Path(filename).name).strip()
    return name or f"document_{uuid.uuid4().hex}"


def file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def extract_pdf(path: Path) -> list[dict]:
    segments = []
    try:
        with fitz.open(path) as pdf:
            for page_number, page in enumerate(pdf, start=1):
                text = page.get_text("text").strip()
                if text:
                    segments.extend(split_segments(text, "Page", page_number))
    except Exception as exc:
        raise DocumentProcessingError(f"Could not read PDF: {exc}") from exc
    return segments


def extract_pptx(path: Path) -> list[dict]:
    segments = []
    try:
        presentation = Presentation(path)
        for slide_number, slide in enumerate(presentation.slides, start=1):
            texts = []
            for shape in slide.shapes:
                if hasattr(shape, "text") and shape.text.strip():
                    texts.append(shape.text.strip())
            if texts:
                segments.extend(split_segments("\n".join(texts), "Slide", slide_number))
    except Exception as exc:
        raise DocumentProcessingError(f"Could not read PPTX: {exc}") from exc
    return segments


def extract_docx(path: Path) -> list[dict]:
    segments = []
    try:
        document = Document(path)
        current_heading = None
        buffer = []
        for paragraph in document.paragraphs:
            text = paragraph.text.strip()
            if not text:
                continue
            if paragraph.style and paragraph.style.name.startswith("Heading"):
                if buffer:
                    segments.extend(split_segments("\n".join(buffer), "Paragraph", len(segments) + 1,
                                                   current_heading))
                    buffer = []
                current_heading = text
            else:
                buffer.append(text)
        if buffer:
            segments.extend(split_segments("\n".join(buffer), "Paragraph", len(segments) + 1,
                                           current_heading))
        for table in document.tables:
            for row in table.rows:
                text = " | ".join(cell.text.strip() for cell in row.cells if cell.text.strip())
                if text:
                    segments.append({
                        "location_type": "Table",
                        "location_number": len(segments) + 1,
                        "section_heading": current_heading,
                        "text": text,
                    })
    except Exception as exc:
        raise DocumentProcessingError(f"Could not read DOCX: {exc}") from exc
    return segments


def split_segments(text: str, location_type: str, location_number: int,
                   heading: str | None = None) -> list[dict]:
    parts = re.split(r"\n\s*\n|\n(?=[A-Z][A-Za-z0-9 /,&()-]{2,}:)", text)
    output = []
    for part in parts:
        clean = re.sub(r"\s+", " ", part).strip()
        if clean:
            output.append({
                "location_type": location_type,
                "location_number": location_number,
                "section_heading": heading,
                "text": clean,
            })
    return output


def extract_document(path: Path) -> list[dict]:
    suffix = path.suffix.lower()
    if suffix == ".pdf":
        return extract_pdf(path)
    if suffix == ".pptx":
        return extract_pptx(path)
    if suffix == ".docx":
        return extract_docx(path)
    raise DocumentProcessingError("Unsupported document type.")


def list_documents(reference_approved: bool | None = None) -> list[dict]:
    if reference_approved is None:
        return fetch_all("SELECT * FROM documents ORDER BY upload_date DESC")
    return fetch_all(
        "SELECT * FROM documents WHERE reference_approved=? ORDER BY upload_date DESC",
        (1 if reference_approved else 0,),
    )


def persist_extracted_content(document_id: str, segments: list[dict]) -> int:
    with get_connection() as connection:
        if not segments:
            connection.execute(
                "UPDATE documents SET extraction_status='Warning', extraction_message=? "
                "WHERE document_id=?",
                ("No extractable text found. Scanned PDFs may require OCR.", document_id),
            )
            connection.commit()
            return 0

        for segment in segments:
            connection.execute(
                "INSERT INTO extracted_content(content_id,document_id,location_type,"
                "location_number,section_heading,extracted_text) VALUES(?,?,?,?,?,?)",
                (
                    uuid.uuid4().hex,
                    document_id,
                    segment["location_type"],
                    segment["location_number"],
                    segment["section_heading"],
                    segment["text"],
                ),
            )
        connection.execute(
            "UPDATE documents SET extraction_status='Extracted', extraction_message=? "
            "WHERE document_id=?",
            (f"Extracted {len(segments)} text segments.", document_id),
        )
        connection.commit()
    return len(segments)


def reextract_document(document_id: str) -> int:
    documents = fetch_all("SELECT * FROM documents WHERE document_id=?", (document_id,))
    if not documents:
        raise ValueError("Document not found.")

    document = documents[0]
    if fetch_all(
        "SELECT content_id FROM extracted_content WHERE document_id=? LIMIT 1",
        (document_id,),
    ):
        raise ValueError("Document already has extracted content.")

    upload_dir = REFERENCE_DIR if document["reference_approved"] else UPLOAD_DIR
    source_path = upload_dir / Path(document["stored_filename"]).name
    if not source_path.is_file():
        raise FileNotFoundError(f"Stored document file was not found: {source_path.name}")

    segments = extract_document(source_path)
    return persist_extracted_content(document_id, segments)


def delete_document(document_id: str) -> None:
    document = fetch_all("SELECT * FROM documents WHERE document_id=?", (document_id,))
    if not document:
        return
    stored = document[0]["stored_filename"]
    with get_connection() as connection:
        connection.execute(
            "UPDATE audit_findings SET claim_id=NULL WHERE claim_id IN "
            "(SELECT claim_id FROM claims WHERE document_id=?)",
            (document_id,),
        )
        connection.execute("DELETE FROM claims WHERE document_id=?", (document_id,))
        connection.execute("DELETE FROM extracted_content WHERE document_id=?", (document_id,))
        connection.execute("DELETE FROM documents WHERE document_id=?", (document_id,))
        connection.commit()
    for base in (Path(__file__).resolve().parent / "data" / "uploads",
                 Path(__file__).resolve().parent / "data" / "references"):
        candidate = base / stored
        if candidate.exists():
            candidate.unlink()
