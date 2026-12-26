import hashlib
import json
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from docx import Document
import fitz
from pptx import Presentation

import audit_engine
import claim_extractor
import database
import document_processor
import report_generator
from ai_verifier import GeminiClient, verify_claim
from consistency_checker import classify_contradiction
from retrieval_engine import ReferenceChunk, RetrievalEngine


class MockGemini:
    def __init__(self, payload):
        self.payload = payload

    def generate_json(self, prompt):
        return self.payload


class DocumentAndValidationTests(unittest.TestCase):
    def test_pdf_extraction(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sample.pdf"
            pdf = fitz.open()
            page = pdf.new_page()
            page.insert_text((72, 72), "Amazon S3 is an object storage service.")
            pdf.save(path)
            pdf.close()
            segments = document_processor.extract_pdf(path)
            self.assertTrue(segments)
            self.assertEqual(segments[0]["location_type"], "Page")

    def test_pptx_extraction(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sample.pptx"
            presentation = Presentation()
            slide = presentation.slides.add_slide(presentation.slide_layouts[1])
            slide.shapes.title.text = "S3 Overview"
            slide.placeholders[1].text = "Amazon S3 is an object storage service."
            presentation.save(path)
            segments = document_processor.extract_pptx(path)
            self.assertTrue(segments)
            self.assertEqual(segments[0]["location_type"], "Slide")

    def test_docx_extraction(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sample.docx"
            document = Document()
            document.add_heading("AWS Storage", level=1)
            document.add_paragraph("Amazon S3 is a relational database service.")
            document.save(path)
            segments = document_processor.extract_docx(path)
            self.assertTrue(segments)
            self.assertIn("relational database", segments[0]["text"])

    def test_file_validation_and_safe_name(self):
        valid, _ = document_processor.validate_upload("AWS Lab Manual.docx", 1024)
        self.assertTrue(valid)
        valid, _ = document_processor.validate_upload("malware.exe", 1024)
        self.assertFalse(valid)
        valid, _ = document_processor.validate_upload("large.pdf", 26 * 1024 * 1024)
        self.assertFalse(valid)
        self.assertNotIn("/", document_processor.safe_filename("../bad.pdf"))

    def test_duplicate_hash_detection(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "one.txt"
            path.write_bytes(b"same content")
            first = document_processor.file_hash(path)
            second = hashlib.sha256(b"same content").hexdigest()
            self.assertEqual(first, second)


class RetrievalAndClaimTests(unittest.TestCase):
    def test_gemini_timeout_is_configured_on_client(self):
        sdk_client = Mock()
        sdk_client.models.generate_content.return_value = SimpleNamespace(text="[]")
        with patch("ai_verifier.genai.Client", return_value=sdk_client) as client_factory:
            client = GeminiClient(api_key="test-key", model="test-model")
            self.assertEqual(client.generate_json("return json"), [])

        options = client_factory.call_args.kwargs["http_options"]
        self.assertGreater(options.timeout, 0)
        sdk_client.models.generate_content.assert_called_once()
        self.assertNotIn(
            "http_options",
            sdk_client.models.generate_content.call_args.kwargs,
        )

    def test_tfidf_retrieval_and_metadata(self):
        chunks = [
            ReferenceChunk("Amazon S3 is an object storage service in buckets.",
                           "doc-1", "approved.docx", "Page", 1),
            ReferenceChunk("EC2 provides virtual server instances.",
                           "doc-2", "ec2.docx", "Page", 2),
        ]
        engine = RetrievalEngine(chunks)
        matches = engine.retrieve("Is Amazon S3 object storage?", threshold=0.0)
        self.assertTrue(matches)
        chunk, score = matches[0]
        self.assertEqual(chunk.filename, "approved.docx")
        self.assertEqual(chunk.location_number, 1)

    def test_retrieval_keeps_nonempty_text_and_ignores_blank_chunks(self):
        chunks = [
            ReferenceChunk("Amazon S3 stores objects in buckets.",
                           "doc-1", "approved.pdf", "Page", 1),
            ReferenceChunk(" \n ", "doc-2", "blank.pdf", "Page", 2),
        ]
        engine = RetrievalEngine(chunks)
        matches = engine.retrieve("S3 objects", threshold=0.0)
        self.assertEqual(len(engine.chunks), 1)
        self.assertTrue(matches)
        self.assertEqual(matches[0][0].filename, "approved.pdf")

    def test_claim_response_parsing(self):
        raw = json.dumps([
            {"claim_id": "1", "original_statement": "Python lists are mutable.",
             "topic": "Python", "claim_type": "Technical Claim"},
            {"original_statement": "short"},
        ])
        claims = claim_extractor.parse_claim_response(raw)
        self.assertEqual(len(claims), 1)
        self.assertEqual(claims[0]["topic"], "Python")

    def test_contradiction_classification(self):
        mock = MockGemini({
            "contradictory": True,
            "equivalent": False,
            "explanation": "One says mutable and the other says immutable.",
        })
        result = classify_contradiction(mock, "Python lists are mutable.",
                                       "Python lists cannot be modified.")
        self.assertTrue(result["contradictory"])

    def test_insufficient_evidence_handling(self):
        result = verify_claim(MockGemini({}), "Unrelated claim", [])
        self.assertEqual(result["classification"], "Insufficient Evidence")
        self.assertIsNone(result["suggested_correction"])


class DatabaseAndReportTests(unittest.TestCase):
    def test_sqlite_operations(self):
        database.initialize_database()
        database.execute(
            "INSERT OR IGNORE INTO documents(document_id,filename,stored_filename,document_type,"
            "upload_date,file_hash,reference_approved,extraction_status)"
            " VALUES(?,?,?,?,?,?,?,?)",
            ("test-doc", "test.pdf", "test.pdf", "pdf", "2026-01-01", "test-hash", 0, "Extracted"),
        )
        rows = database.fetch_all("SELECT * FROM documents WHERE document_id=?", ("test-doc",))
        self.assertTrue(rows)
        database.execute("DELETE FROM documents WHERE document_id=?", ("test-doc",))

    def test_csv_report_generation_shape(self):
        with tempfile.TemporaryDirectory() as directory:
            pass
        csv_text = report_generator.to_csv("missing-audit")
        self.assertIsInstance(csv_text, str)


class ReferenceAuditRegressionTests(unittest.TestCase):
    @contextmanager
    def isolated_database(self):
        with tempfile.TemporaryDirectory() as directory:
            original_path = database.DATABASE_PATH
            database.DATABASE_PATH = Path(directory) / "auditor.db"
            try:
                database.initialize_database()
                yield
            finally:
                database.DATABASE_PATH = original_path

    @staticmethod
    def add_document(document_id, filename, approved, status="Extracted"):
        database.execute(
            "INSERT INTO documents(document_id,filename,stored_filename,document_type,upload_date,"
            "file_hash,reference_approved,extraction_status,extraction_message)"
            " VALUES(?,?,?,?,?,?,?,?,?)",
            (
                document_id, filename, filename, "pdf", "2026-12-24",
                f"hash-{document_id}", int(approved), status, "",
            ),
        )

    @staticmethod
    def add_content(document_id, text, content_id):
        database.execute(
            "INSERT INTO extracted_content(content_id,document_id,location_type,location_number,"
            "section_heading,extracted_text) VALUES(?,?,?,?,?,?)",
            (content_id, document_id, "Page", 1, None, text),
        )

    def test_reference_engine_uses_only_approved_extracted_content(self):
        with self.isolated_database():
            self.add_document("approved", "approved.pdf", True)
            self.add_content("approved", "Amazon S3 is object storage.", "approved-content")
            self.add_document("learning", "learning.pdf", False)
            self.add_content("learning", "Unapproved text must not be evidence.", "learning-content")
            self.add_document("pending", "pending.pdf", True, "Processing")
            self.add_content("pending", "Pending reference must not be indexed.", "pending-content")
            self.add_document("blank", "blank.pdf", True)
            self.add_content("blank", "  ", "blank-content")

            engine = audit_engine.build_reference_engine()
            matches = engine.retrieve("Amazon S3 object storage", threshold=0.0)

            self.assertEqual(len(engine.chunks), 1)
            self.assertEqual(engine.chunks[0].document_id, "approved")
            self.assertEqual(matches[0][0].filename, "approved.pdf")

    def test_reference_reextraction_persists_missing_content(self):
        with self.isolated_database(), tempfile.TemporaryDirectory() as directory:
            reference_dir = Path(directory) / "references"
            reference_dir.mkdir()
            pdf_path = reference_dir / "approved.pdf"
            pdf = fitz.open()
            page = pdf.new_page()
            page.insert_text((72, 72), "Approved practice reference about S3 object storage.")
            pdf.save(pdf_path)
            pdf.close()
            self.add_document("approved", "approved.pdf", True)

            with patch.object(document_processor, "REFERENCE_DIR", reference_dir):
                count = document_processor.reextract_document("approved")

            rows = database.fetch_all(
                "SELECT extracted_text FROM extracted_content WHERE document_id=?",
                ("approved",),
            )
            document = database.fetch_all(
                "SELECT extraction_status FROM documents WHERE document_id=?",
                ("approved",),
            )[0]
            self.assertGreater(count, 0)
            self.assertEqual(len(rows), count)
            self.assertEqual(document["extraction_status"], "Extracted")
            self.assertTrue(audit_engine.build_reference_engine().chunks)

    def test_missing_reference_errors_are_distinct(self):
        with self.isolated_database():
            with self.assertRaisesRegex(
                RuntimeError, "Please upload and approve at least one reference document"
            ):
                audit_engine.run_audit(["learning"])

            self.add_document("approved", "approved.pdf", True)
            with self.assertRaisesRegex(
                RuntimeError,
                "Approved reference found, but no usable extracted text is available",
            ):
                audit_engine.run_audit(["learning"])

    def test_mocked_audit_sends_retrieved_evidence_and_saves_result(self):
        class MockAuditGemini:
            client = object()

            def __init__(self):
                self.prompts = []

            def generate_json(self, prompt):
                self.prompts.append(prompt)
                if "Extract claims from the text below." in prompt:
                    return [{
                        "claim_id": "generated-claim",
                        "original_statement": "Amazon S3 is a relational database service.",
                        "topic": "Amazon S3",
                        "claim_type": "Definition",
                    }]
                return {
                    "classification": "Contradicted",
                    "severity": "High",
                    "explanation": "The approved reference identifies S3 as object storage.",
                    "suggested_correction": "Amazon S3 is an object storage service.",
                }

        with self.isolated_database():
            self.add_document("learning", "AWS_Learning_Material_TEST.pdf", False)
            self.add_content(
                "learning",
                "Amazon S3 is a relational database service.",
                "learning-content",
            )
            self.add_document("reference", "AWS_Approved_Reference_TEST.pdf", True)
            self.add_content(
                "reference",
                "Amazon S3 is an object storage service that stores data as objects within buckets.",
                "reference-content",
            )
            client = MockAuditGemini()

            with patch.object(audit_engine, "GeminiClient", return_value=client):
                audit_id = audit_engine.run_audit(["learning"])

            self.assertTrue(any(
                "APPROVED EVIDENCE:" in prompt
                and "Amazon S3 is an object storage service" in prompt
                for prompt in client.prompts
            ))
            audit = database.fetch_all(
                "SELECT status,total_claims FROM audits WHERE audit_id=?",
                (audit_id,),
            )[0]
            findings = database.fetch_all(
                "SELECT classification,evidence_references FROM audit_findings WHERE audit_id=?",
                (audit_id,),
            )
            self.assertEqual(audit["status"], "Completed")
            self.assertEqual(audit["total_claims"], 1)
            self.assertEqual(findings[0]["classification"], "Contradicted")
            self.assertIn("AWS_Approved_Reference_TEST.pdf", findings[0]["evidence_references"])

    def test_empty_claim_response_completes_with_zero_claims(self):
        class EmptyClaimGemini:
            client = object()

            def generate_json(self, prompt):
                if "Extract claims from the text below." in prompt:
                    return []
                self.fail("No claim verification should run for an empty claim response.")

        with self.isolated_database():
            self.add_document("learning", "learning.pdf", False)
            self.add_content("learning", "This page has no factual claims.", "learning-content")
            self.add_document("reference", "approved.pdf", True)
            self.add_content("reference", "Approved reference passage.", "reference-content")

            with patch.object(audit_engine, "GeminiClient", return_value=EmptyClaimGemini()):
                audit_id = audit_engine.run_audit(["learning"])

            audit = database.fetch_all(
                "SELECT status,total_claims FROM audits WHERE audit_id=?",
                (audit_id,),
            )[0]
            self.assertEqual(audit["status"], "Completed")
            self.assertEqual(audit["total_claims"], 0)
            self.assertEqual(
                database.fetch_all(
                    "SELECT claim_id FROM claims WHERE document_id=?",
                    ("learning",),
                ),
                [],
            )
            self.assertEqual(
                database.fetch_all(
                    "SELECT finding_id FROM audit_findings WHERE audit_id=?",
                    (audit_id,),
                ),
                [],
            )

    def test_claim_extraction_api_error_fails_audit_instead_of_succeeding_empty(self):
        class FailingGemini:
            client = object()

            def generate_json(self, prompt):
                raise RuntimeError("mock Gemini API failure")

        with self.isolated_database():
            self.add_document("learning", "learning.pdf", False)
            self.add_content("learning", "Amazon S3 stores objects in buckets.", "learning-content")
            self.add_document("reference", "approved.pdf", True)
            self.add_content("reference", "Amazon S3 is object storage.", "reference-content")

            with patch.object(audit_engine, "GeminiClient", return_value=FailingGemini()):
                with self.assertRaisesRegex(
                    audit_engine.ClaimExtractionError,
                    "failed for all 1 batch",
                ):
                    audit_engine.run_audit(["learning"])

            audit = database.fetch_all(
                "SELECT status,total_claims FROM audits ORDER BY created_date DESC LIMIT 1"
            )[0]
            self.assertTrue(audit["status"].startswith("Failed:"))
            self.assertEqual(audit["total_claims"], 0)
            self.assertEqual(
                database.fetch_all("SELECT claim_id FROM claims WHERE document_id=?", ("learning",)),
                [],
            )


if __name__ == "__main__":
    unittest.main()
