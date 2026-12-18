"""Produce a UTF-8 text report from a local document upload."""

from hashlib import sha256
from io import BytesIO
from pathlib import Path

from pypdf import PdfReader

MAX_UPLOAD = 2 * 1024 * 1024


def make_report(name: str, data: bytes) -> bytes:
    if name.lower().endswith(".pdf"):
        reader = PdfReader(BytesIO(data))
        if reader.is_encrypted or len(reader.pages) > 100:
            raise ValueError("Choose an unencrypted PDF of at most 100 pages.")
        text = "\n\n".join(page.extract_text() or "" for page in reader.pages)
    else:
        text = data.decode("utf-8-sig")
    if not text.strip() or "\x00" in text:
        raise ValueError(
            "The document needs readable text. Scanned PDFs require OCR first."
        )
    if len(text) > MAX_UPLOAD:
        raise ValueError("Extracted text exceeds the report limit.")
    return (
        f"Document review: {Path(name).name}\n"
        f"Words: {len(text.split())}\nSource SHA-256: {sha256(data).hexdigest()}\n"
        f"\nExtracted text\n{'=' * 14}\n{text}\n"
    ).encode()
