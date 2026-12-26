import os
from pathlib import Path
from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
UPLOAD_DIR = DATA_DIR / "uploads"
REFERENCE_DIR = DATA_DIR / "references"
DATABASE_PATH = DATA_DIR / "auditor.db"

load_dotenv(BASE_DIR / ".env")

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-flash-latest")
GEMINI_TIMEOUT_SECONDS = int(os.getenv("GEMINI_TIMEOUT_SECONDS", "60"))
GEMINI_MAX_RETRIES = int(os.getenv("GEMINI_MAX_RETRIES", "2"))
RETRIEVAL_THRESHOLD = float(os.getenv("RETRIEVAL_THRESHOLD", "0.15"))
MAX_UPLOAD_MB = int(os.getenv("MAX_UPLOAD_MB", "25"))

ALLOWED_EXTENSIONS = {".pdf", ".pptx", ".docx"}

for directory in (DATA_DIR, UPLOAD_DIR, REFERENCE_DIR, BASE_DIR / "assets",
                  BASE_DIR / "sample_documents", BASE_DIR / "tests"):
    directory.mkdir(parents=True, exist_ok=True)
