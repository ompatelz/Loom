import hashlib
from io import BytesIO

import pytest
from pypdf import PdfWriter
from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject

from loom.documents import MAX_UPLOAD, make_report


def test_pdf_text_is_extracted():
    writer = PdfWriter()
    page = writer.add_blank_page(width=300, height=300)
    font = DictionaryObject(
        {
            NameObject("/Type"): NameObject("/Font"),
            NameObject("/Subtype"): NameObject("/Type1"),
            NameObject("/BaseFont"): NameObject("/Helvetica"),
        }
    )
    page[NameObject("/Resources")] = DictionaryObject(
        {NameObject("/Font"): DictionaryObject({NameObject("/F1"): font})}
    )
    stream = DecodedStreamObject()
    stream.set_data(b"BT /F1 12 Tf 10 20 Td (Quarterly review) Tj ET")
    page[NameObject("/Contents")] = writer._add_object(stream)
    data = BytesIO()
    writer.write(data)
    report = make_report("quarter.pdf", data.getvalue())
    assert b"Quarterly review" in report and b"Words: 2" in report


@pytest.mark.parametrize("name", ["notes.txt", "NOTES.MD"])
def test_text_report_counts_words_and_strips_bom(name):
    report = make_report(name, b"\xef\xbb\xbfone two three")
    assert b"Words: 3" in report and b"\xef\xbb\xbf" not in report
    assert hashlib.sha256(b"\xef\xbb\xbfone two three").hexdigest().encode() in report


@pytest.mark.parametrize("data", [b"", b"  \n", b"a\x00b", b"\xff\xfe"])
def test_unreadable_text_is_rejected(data):
    with pytest.raises(ValueError):
        make_report("notes.txt", data)


def test_oversized_text_is_rejected():
    with pytest.raises(ValueError, match="report limit"):
        make_report("notes.txt", b"a" * (MAX_UPLOAD + 1))


def test_pdf_without_text_is_rejected():
    writer, data = PdfWriter(), BytesIO()
    writer.add_blank_page(width=10, height=10)
    writer.write(data)
    with pytest.raises(ValueError, match="readable text"):
        make_report("scan.pdf", data.getvalue())
