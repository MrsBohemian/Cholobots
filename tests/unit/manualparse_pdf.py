# ABOUTME: Builds a tiny synthetic PDF 1.4 for manualparse tests: Helvetica text runs, an optional ruled table, an optional image.
# ABOUTME: Fully made up; no manufacturer content. A helper module, not a test file.
from __future__ import annotations

from dataclasses import dataclass

PAGE_WIDTH = 612
PAGE_HEIGHT = 792
FONT_SIZE = 10.0


@dataclass(frozen=True)
class TextRun:
    x: float
    y: float  # baseline measured from the bottom of the page, as in PDF user space
    text: str
    size: float = FONT_SIZE


@dataclass(frozen=True)
class RuledTable:
    """A grid of ruled lines: columns x positions and rows y positions, both ascending in drawing order."""

    xs: tuple[float, ...]
    ys: tuple[float, ...]


def _escape(text: str) -> str:
    return text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def _content(runs: list[TextRun], table: RuledTable | None, with_image: bool) -> bytes:
    parts: list[str] = []
    for run in runs:
        parts.append(f"BT /F1 {run.size} Tf {run.x} {run.y} Td ({_escape(run.text)}) Tj ET")
    if table is not None:
        parts.append("0.5 w")
        for y in table.ys:
            parts.append(f"{table.xs[0]} {y} m {table.xs[-1]} {y} l S")
        for x in table.xs:
            parts.append(f"{x} {table.ys[0]} m {x} {table.ys[-1]} l S")
    if with_image:
        parts.append("q 50 0 0 50 400 600 cm /Im1 Do Q")
    return "\n".join(parts).encode("latin-1")


def build_pdf(
    pages: list[list[TextRun]],
    ruled_table: dict[int, RuledTable] | None = None,
    image_on: set[int] | None = None,
) -> bytes:
    """Page numbers in `ruled_table` and `image_on` are 1-based."""
    ruled_table = ruled_table or {}
    image_on = image_on or set()
    count = len(pages)
    # Object numbers: 1 catalog, 2 pages, 3 font, 4 image, then a page and its content stream per page.
    page_ids = [5 + 2 * i for i in range(count)]
    objects: dict[int, bytes] = {
        1: b"<< /Type /Catalog /Pages 2 0 R >>",
        2: ("<< /Type /Pages /Kids [" + " ".join(f"{p} 0 R" for p in page_ids) + f"] /Count {count} >>").encode(),
        3: b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        4: (
            b"<< /Type /XObject /Subtype /Image /Width 1 /Height 1 /ColorSpace /DeviceGray "
            b"/BitsPerComponent 8 /Length 1 >>\nstream\n\x80\nendstream"
        ),
    }
    for i, runs in enumerate(pages):
        number = i + 1
        stream = _content(runs, ruled_table.get(number), number in image_on)
        resources = "/Font << /F1 3 0 R >>"
        if number in image_on:
            resources += " /XObject << /Im1 4 0 R >>"
        objects[page_ids[i]] = (
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {PAGE_WIDTH} {PAGE_HEIGHT}] "
            f"/Resources << {resources} >> /Contents {page_ids[i] + 1} 0 R >>"
        ).encode()
        objects[page_ids[i] + 1] = (
            f"<< /Length {len(stream)} >>\nstream\n".encode() + stream + b"\nendstream"
        )

    out = bytearray(b"%PDF-1.4\n")
    offsets: dict[int, int] = {}
    for number in sorted(objects):
        offsets[number] = len(out)
        out += f"{number} 0 obj\n".encode() + objects[number] + b"\nendobj\n"
    xref = len(out)
    size = max(objects) + 1
    out += f"xref\n0 {size}\n".encode() + b"0000000000 65535 f \n"
    for number in range(1, size):
        out += f"{offsets[number]:010d} 00000 n \n".encode()
    out += f"trailer\n<< /Size {size} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode()
    return bytes(out)
