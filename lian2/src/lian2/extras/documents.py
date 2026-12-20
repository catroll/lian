"""Thin wrappers around Word, Excel and PDF libraries.

Install the optional dependency with ``pip install lian2[docs]``. The
wrappers keep the library objects out of the call sites for the common
read/write cases; use ``python-docx``, ``openpyxl``, ``pypdf`` or
``reportlab`` directly for advanced editing.
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from typing import Any

try:
    from docx import Document  # ty: ignore[import-not-found]
except ImportError as error:  # pragma: no cover - exercised without extras
    raise ImportError("install lian2[docs] to use lian2.extras.documents") from error

try:
    from openpyxl import Workbook, load_workbook  # ty: ignore[import-not-found]
except ImportError as error:  # pragma: no cover
    raise ImportError("install lian2[docs] to use lian2.extras.documents") from error

try:
    from pypdf import PdfReader  # ty: ignore[import-not-found]
except ImportError as error:  # pragma: no cover
    raise ImportError("install lian2[docs] to use lian2.extras.documents") from error

try:
    from reportlab.lib.pagesizes import A4  # ty: ignore[import-not-found]
    from reportlab.pdfgen import canvas  # ty: ignore[import-not-found]
except ImportError as error:  # pragma: no cover
    raise ImportError("install lian2[docs] to use lian2.extras.documents") from error


def read_docx(path: str | os.PathLike[str]) -> list[str]:
    """Return paragraph texts from a Word document."""
    document = Document(str(path))
    return [paragraph.text for paragraph in document.paragraphs]


def write_docx(path: str | os.PathLike[str], paragraphs: Sequence[str]) -> None:
    """Write one Word paragraph per string."""
    document = Document()
    for text in paragraphs:
        document.add_paragraph(text)
    document.save(str(path))


def read_xlsx(path: str | os.PathLike[str]) -> dict[str, list[list[Any]]]:
    """Return ``{sheet_name: rows}`` from an Excel workbook."""
    workbook = load_workbook(str(path), read_only=True, data_only=True)
    try:
        result: dict[str, list[list[Any]]] = {}
        for sheet in workbook.worksheets:
            result[sheet.title] = [
                list(row) for row in sheet.iter_rows(values_only=True)
            ]
        return result
    finally:
        workbook.close()


def write_xlsx(
    path: str | os.PathLike[str], sheets: Mapping[str, Sequence[Sequence[Any]]]
) -> None:
    """Write an Excel workbook from ``{sheet_name: rows}``."""
    workbook = Workbook()
    default = workbook.active
    first = True
    for name, rows in sheets.items():
        sheet = default if first else workbook.create_sheet(title=name)
        if first:
            sheet.title = name
            first = False
        for row in rows:
            sheet.append(list(row))
    workbook.save(str(path))


def read_pdf(path: str | os.PathLike[str]) -> list[str]:
    """Return extracted text for each PDF page."""
    reader = PdfReader(str(path))
    return [page.extract_text() or "" for page in reader.pages]


def write_pdf(path: str | os.PathLike[str], lines: Sequence[str]) -> None:
    """Write a simple text PDF, starting a new page when the page is full."""
    pdf = canvas.Canvas(str(path), pagesize=A4)
    width, height = A4
    margin = 40
    y = height - margin
    pdf.setFont("Helvetica", 11)
    for line in lines:
        if y < margin:
            pdf.showPage()
            pdf.setFont("Helvetica", 11)
            y = height - margin
        pdf.drawString(margin, y, line)
        y -= 16
    pdf.save()
    _ = width  # kept for readers who adjust the layout
