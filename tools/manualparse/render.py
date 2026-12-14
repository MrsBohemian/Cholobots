# ABOUTME: The render tool: rasterises one PDF page, or a crop of it, to PNG bytes with pypdfium2.
# ABOUTME: Crop boxes are in PDF points with a top-left origin, the same coordinates the words tool reports.
from __future__ import annotations

from io import BytesIO
from pathlib import Path

import pypdfium2

from tools.manualparse.document import check_page

DEFAULT_DPI = 150
POINTS_PER_INCH = 72

Crop = tuple[float, float, float, float]


def _crop_margins(crop: Crop, width: float, height: float) -> tuple[float, float, float, float]:
    """Convert (x0, top, x1, bottom) into pdfium's (left, bottom, right, top) margins to cut away."""
    x0, top, x1, bottom = crop
    if not x0 < x1 or not top < bottom:
        raise ValueError(f"crop {crop} must satisfy x0 < x1 and top < bottom")
    if x0 < 0 or top < 0 or x1 > width or bottom > height:
        raise ValueError(f"crop {crop} is outside the page, which is {width:g} x {height:g} points")
    return (x0, height - bottom, width - x1, top)


def render_page(pdf_path: str | Path, page: int, *, dpi: int = DEFAULT_DPI, crop: Crop | None = None) -> bytes:
    """Render a 1-based PDF page to PNG bytes. Raises PageOutOfRange or ValueError."""
    if dpi <= 0:
        raise ValueError(f"dpi must be positive, got {dpi}")
    pdf = pypdfium2.PdfDocument(str(pdf_path))
    try:
        check_page(page, len(pdf))
        pdf_page = pdf[page - 1]
        try:
            width, height = pdf_page.get_size()
            margins = _crop_margins(crop, width, height) if crop is not None else (0, 0, 0, 0)
            bitmap = pdf_page.render(scale=dpi / POINTS_PER_INCH, crop=margins)
            buffer = BytesIO()
            bitmap.to_pil().save(buffer, format="PNG")
            return buffer.getvalue()
        finally:
            pdf_page.close()
    finally:
        pdf.close()
