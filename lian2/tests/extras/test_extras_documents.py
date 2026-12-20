import pytest

pytest.importorskip("docx")
pytest.importorskip("openpyxl")
pytest.importorskip("pypdf")
pytest.importorskip("reportlab")

from lian2.extras import documents


def test_docx_roundtrip(tmp_path):
    path = tmp_path / "sample.docx"
    documents.write_docx(path, ["First paragraph", "Second paragraph"])
    assert documents.read_docx(path) == ["First paragraph", "Second paragraph"]


def test_xlsx_roundtrip(tmp_path):
    path = tmp_path / "sample.xlsx"
    documents.write_xlsx(path, {"one": [["a", 1], ["b", 2]], "two": [["x"]]})
    assert documents.read_xlsx(path) == {
        "one": [["a", 1], ["b", 2]],
        "two": [["x"]],
    }


def test_pdf_roundtrip(tmp_path):
    path = tmp_path / "sample.pdf"
    documents.write_pdf(path, ["Hello PDF", "Second line"])
    pages = documents.read_pdf(path)
    assert len(pages) == 1
    assert "Hello PDF" in pages[0]
    assert "Second line" in pages[0]
