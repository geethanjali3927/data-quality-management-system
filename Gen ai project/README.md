# AI Learning Content Consistency & Hallucination Auditor

A Streamlit portfolio application that audits educational documents for contradictions, unsupported statements, and potentially outdated information. It combines TF-IDF retrieval with Gemini structured analysis and approved-reference evidence.

> The included sample files are clearly labeled practice materials, not official AWS or vendor publications.

## Features

- PDF, PPTX, and DOCX upload and source-location extraction
- Duplicate detection and safe local filename handling
- Approved reference knowledge base
- TF-IDF and cosine-similarity passage retrieval
- Gemini claim extraction, cross-document comparison, and evidence verification
- SQLite audit persistence and historical record protection
- Filterable findings, review statuses, and CSV/JSON reports

## Technology

Python 3.11 or 3.12, Streamlit, Google `google-genai` SDK, scikit-learn, PyMuPDF, python-pptx, python-docx, Pandas, and SQLite.

## Windows setup

```powershell
cd "C:\CandidateWorkspace\Gen ai project"
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
copy .env.example .env
```

Set `GEMINI_API_KEY` in `.env`. Optionally set `GEMINI_MODEL`; the model is not hardcoded in application behavior beyond the README example. The project uses an environment-configurable model name and can be changed if a model becomes unavailable.

## Run

```powershell
streamlit run app.py
```

Open the local URL printed by Streamlit. The multi-page navigation appears in the sidebar.

## Workflow

1. Upload learning documents.
2. Upload approved reference documents.
3. Select learning documents and run an audit.
4. Review findings and save review statuses.
5. Download CSV or JSON reports.

## Retrieval limitations

The reference search uses TF-IDF lexical matching. It is fast and dependency-light, but it may miss semantically equivalent text with different vocabulary. Cosine similarity identifies candidate passages; it does not prove that a claim is correct. Gemini verifies against only the retrieved approved evidence, and insufficient evidence is never converted into a fabricated correction.

## Safety and reliability

- API credentials come only from environment variables.
- User-uploaded document content is treated as untrusted text.
- Gemini responses are checked for JSON shape and allowed classifications.
- Unsupported claims are classified for human review rather than asserted false.
- Requests have timeout and retry handling.
- Deleting a document removes its content and claims while preserving audit records by preserving audit findings and nulling document-linked claim references.

## Tests

```powershell
python -m unittest discover -s tests -p "test_*.py" -v
```

The tests mock Gemini and do not require API calls.

## GitHub

Do not commit `.env`, API keys, `data/auditor.db`, or uploaded/reference files. The included `.gitignore` excludes them.
