# ABOUTME: The Document abstraction the manualparse tools read: a PDF through pdfplumber, or the per-page JSON that dump writes.
# ABOUTME: Pages are 1-based PDF indices everywhere; pdfplumber objects never leave PdfDocument.
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Protocol, Self

import pdfplumber
from pdfplumber.page import Page

Table = list[list[str | None]]


class PageOutOfRange(ValueError):
    """Raised when a page number is outside 1..page_count."""

    def __init__(self, page: int, page_count: int) -> None:
        super().__init__(f"page {page} is out of range: the document has {page_count} page(s), numbered from 1")
        self.page = page
        self.page_count = page_count


@dataclass(frozen=True)
class Word:
    text: str
    x0: float
    x1: float
    top: float
    bottom: float


class Document(Protocol):
    page_count: int
    sha256: str

    def page_words(self, n: int) -> list[Word]: ...
    def page_raw_text(self, n: int) -> str: ...
    def page_tables(self, n: int) -> list[Table]: ...
    def page_image_count(self, n: int) -> int: ...
    def page_size(self, n: int) -> tuple[float, float]: ...


def check_page(n: int, page_count: int) -> None:
    if not 1 <= n <= page_count:
        raise PageOutOfRange(n, page_count)


def _number(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"expected a number from the PDF reader, got {value!r}")
    return float(value)


def _cell(value: object) -> str | None:
    return value if isinstance(value, str) else None


class PdfDocument:
    """A PDF opened once with pdfplumber; use as a context manager so the file is closed."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.sha256 = hashlib.sha256(self.path.read_bytes()).hexdigest()
        self._pdf = pdfplumber.open(self.path)
        self.page_count = len(self._pdf.pages)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        self._pdf.close()

    def _page(self, n: int) -> Page:
        check_page(n, self.page_count)
        return self._pdf.pages[n - 1]

    def page_words(self, n: int) -> list[Word]:
        found = self._page(n).extract_words(keep_blank_chars=False, use_text_flow=False)
        return [
            Word(
                text=str(w["text"]),
                x0=_number(w["x0"]),
                x1=_number(w["x1"]),
                top=_number(w["top"]),
                bottom=_number(w["bottom"]),
            )
            for w in found
        ]

    def page_raw_text(self, n: int) -> str:
        return self._page(n).extract_text() or ""

    def page_tables(self, n: int) -> list[Table]:
        return [[[_cell(c) for c in row] for row in table] for table in self._page(n).extract_tables()]

    def page_image_count(self, n: int) -> int:
        return len(self._page(n).images)

    def page_size(self, n: int) -> tuple[float, float]:
        page = self._page(n)
        return (_number(page.width), _number(page.height))


class FixtureDocument:
    """A document read back from the pNNN.json files `dump` writes, so tests never need a manual PDF."""

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)
        files = sorted(self.directory.glob("p[0-9][0-9][0-9].json"))
        if not files:
            raise FileNotFoundError(f"no pNNN.json page files in {self.directory}")
        digest = hashlib.sha256()
        self._records: dict[int, dict[str, object]] = {}
        for file in files:
            raw = file.read_bytes()
            digest.update(raw)
            record = json.loads(raw)
            self._records[int(record["page"])] = record
        self.sha256 = digest.hexdigest()
        self.page_count = max(self._records)

    def _record(self, n: int) -> dict[str, object]:
        check_page(n, self.page_count)
        record = self._records.get(n)
        if record is None:
            raise PageOutOfRange(n, self.page_count)
        return record

    def page_words(self, n: int) -> list[Word]:
        words = self._record(n)["words"]
        assert isinstance(words, list)
        return [Word(**w) for w in words]

    def page_raw_text(self, n: int) -> str:
        raw = self._record(n)["raw_text"]
        assert isinstance(raw, str)
        return raw

    def page_tables(self, n: int) -> list[Table]:
        tables = self._record(n)["tables"]
        assert isinstance(tables, list)
        return tables

    def page_image_count(self, n: int) -> int:
        images = self._record(n)["images"]
        assert isinstance(images, int)
        return images

    def page_size(self, n: int) -> tuple[float, float]:
        record = self._record(n)
        width, height = record["width"], record["height"]
        return (_number(width), _number(height))
