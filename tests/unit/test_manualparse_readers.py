# ABOUTME: Tests the manualparse read tools and CLI on a synthetic PDF built in the test, and the fixture round trip.
# ABOUTME: No manufacturer PDF is read; the text layer here is made up.
import json

import pytest

from tests.unit.manualparse_pdf import RuledTable, TextRun, build_pdf
from tools.manualparse import readers
from tools.manualparse.__main__ import main
from tools.manualparse.document import FixtureDocument, PageOutOfRange, PdfDocument

DIGIT_WIDTH = 5.56  # Helvetica at 10 pt


@pytest.fixture
def pdf_path(tmp_path):
    kerned_gap = 4.5  # wider than pdfplumber's own 3 pt word tolerance, narrower than one digit
    pages = [
        [
            TextRun(72, 700, "Parts"),
            TextRun(72, 680, "65"),
            TextRun(72 + 2 * DIGIT_WIDTH + kerned_gap, 680, "103"),
            TextRun(72, 660, "2"),
            TextRun(72 + DIGIT_WIDTH + 40, 660, "4"),
        ],
        [TextRun(72, 700, "A"), TextRun(100, 700, "B"), TextRun(140, 700, "C"), TextRun(72, 600, "1"), TextRun(100, 600, "2"), TextRun(140, 600, "3")],
        [],
    ]
    table = RuledTable(xs=(60, 120, 180, 240), ys=(500, 520, 540))
    path = tmp_path / "synthetic.pdf"
    path.write_bytes(build_pdf(pages, ruled_table={2: table}, image_on={1}))
    return path


def test_pages_counts_chars_images_and_lists_blank_page(pdf_path):
    with PdfDocument(pdf_path) as doc:
        summary = readers.pages(doc)
    assert summary.page_count == 3
    assert [p.images for p in summary.pages] == [1, 0, 0]
    assert summary.pages[0].chars > 0
    assert summary.pages[2].chars == 0
    assert summary.no_text_pages == [3]


def test_text_rejoins_kerned_code_and_keeps_distant_quantities_apart(pdf_path):
    with PdfDocument(pdf_path) as doc:
        body = readers.text(doc, 1)
    lines = body.split("\n")
    assert "65103" in lines
    assert "2 4" in lines


def test_words_positions_match_where_runs_were_drawn(pdf_path):
    with PdfDocument(pdf_path) as doc:
        found = {word.text: word for word in readers.words(doc, 1)}
    parts = found["Parts"]
    assert parts.x0 == pytest.approx(72, abs=1)
    # PDF y is measured from the bottom; pdfplumber's top is measured from the top of the 792 pt page.
    assert parts.bottom == pytest.approx(792 - 700 + 2.1, abs=3)
    assert found["65103"].x0 == pytest.approx(72, abs=1)


def test_tables_finds_the_ruled_grid(pdf_path):
    with PdfDocument(pdf_path) as doc:
        tables = readers.tables(doc, 2)
    assert len(tables) == 1
    assert len(tables[0]) == 2
    assert all(len(row) == 3 for row in tables[0])


def test_dump_writes_page_json_and_fixture_document_reads_it_back(pdf_path, tmp_path, capsys):
    out = tmp_path / "store"
    for page in (1, 2, 3):
        assert main(["dump", str(pdf_path), "--page", str(page), "--out", str(out)]) == 0
    assert (out / "p001.json").is_file()
    printed = capsys.readouterr().out.strip().splitlines()
    assert printed[0] == str(out / "p001.json")

    fixture = FixtureDocument(out)
    with PdfDocument(pdf_path) as doc:
        assert fixture.page_count == doc.page_count
        for page in (1, 2, 3):
            assert readers.text(fixture, page) == readers.text(doc, page)
            assert readers.words(fixture, page) == readers.words(doc, page)
            assert readers.tables(fixture, page) == readers.tables(doc, page)
            assert fixture.page_image_count(page) == doc.page_image_count(page)
            assert fixture.page_size(page) == doc.page_size(page)


def test_dump_record_keeps_raw_and_normalised_text(pdf_path, tmp_path):
    with PdfDocument(pdf_path) as doc:
        record = readers.dump(doc, 1)
    assert "65103" in record.text
    assert "65 103" in record.raw_text
    assert record.images == 1


def test_pages_cli_prints_json(pdf_path, capsys):
    assert main(["pages", str(pdf_path)]) == 0
    assert json.loads(capsys.readouterr().out)["page_count"] == 3


def test_text_cli_raw_flag(pdf_path, capsys):
    assert main(["text", str(pdf_path), "--page", "1", "--raw"]) == 0
    assert "Parts" in json.loads(capsys.readouterr().out)["text"]


@pytest.mark.parametrize("page", [0, 4])
def test_out_of_range_page_exits_2_with_message_on_stderr(pdf_path, capsys, page):
    assert main(["text", str(pdf_path), "--page", str(page)]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert f"page {page} is out of range" in captured.err


def test_missing_pdf_exits_2(tmp_path, capsys):
    assert main(["pages", str(tmp_path / "nope.pdf")]) == 2
    assert "nope.pdf" in capsys.readouterr().err


def test_page_out_of_range_error_type(pdf_path):
    with PdfDocument(pdf_path) as doc, pytest.raises(PageOutOfRange):
        readers.text(doc, 9)
