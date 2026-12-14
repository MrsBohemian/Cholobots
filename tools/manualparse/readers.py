# ABOUTME: The read tools as pure functions over a Document: pages, text, words, tables and dump.
# ABOUTME: Text and words are normalised (kerned digit groups rejoined); raw text is kept beside them in dump.
from __future__ import annotations

from dataclasses import dataclass

from tools.manualparse.document import Document, Table, Word, check_page
from tools.manualparse.normalise import join_kerned_digits, words_to_text


@dataclass(frozen=True)
class PageSummary:
    page: int
    chars: int
    images: int


@dataclass(frozen=True)
class PagesSummary:
    page_count: int
    pages: list[PageSummary]
    no_text_pages: list[int]


@dataclass(frozen=True)
class PageRecord:
    page: int
    width: float
    height: float
    text: str
    raw_text: str
    words: list[Word]
    tables: list[Table]
    images: int


def words(doc: Document, page: int) -> list[Word]:
    check_page(page, doc.page_count)
    return join_kerned_digits(doc.page_words(page))


def text(doc: Document, page: int) -> str:
    return words_to_text(words(doc, page))


def tables(doc: Document, page: int) -> list[Table]:
    check_page(page, doc.page_count)
    return doc.page_tables(page)


def pages(doc: Document) -> PagesSummary:
    summaries = [
        PageSummary(page=n, chars=len(text(doc, n)), images=doc.page_image_count(n))
        for n in range(1, doc.page_count + 1)
    ]
    return PagesSummary(
        page_count=doc.page_count,
        pages=summaries,
        no_text_pages=[s.page for s in summaries if s.chars == 0],
    )


def dump(doc: Document, page: int) -> PageRecord:
    check_page(page, doc.page_count)
    width, height = doc.page_size(page)
    normalised = words(doc, page)
    return PageRecord(
        page=page,
        width=width,
        height=height,
        text=words_to_text(normalised),
        raw_text=doc.page_raw_text(page),
        words=normalised,
        tables=doc.page_tables(page),
        images=doc.page_image_count(page),
    )
