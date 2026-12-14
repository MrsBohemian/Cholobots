# ABOUTME: Checks the committed LCHP108 page fixtures and the hand-made golden draft agree with each other.
# ABOUTME: Reads only tests/fixtures/manualparse/lchp108; the manual PDF is not in the repo.
import re
from pathlib import Path

import pytest

from tools.manualparse import readers
from tools.manualparse.document import FixtureDocument, PageOutOfRange
from tools.manualparse.draft import load_draft

FIXTURE_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "manualparse" / "lchp108"
LIST_PAGES = (6, 7)


@pytest.fixture(scope="module")
def doc():
    return FixtureDocument(FIXTURE_DIR)


@pytest.fixture(scope="module")
def golden():
    return load_draft(FIXTURE_DIR / "golden.json")


def test_fixture_document_loads_the_three_committed_pages(doc):
    assert doc.page_count == 18
    assert "PARTS LIST" in readers.text(doc, 7)
    assert "WALL PANELS" in readers.text(doc, 18)
    with pytest.raises(PageOutOfRange):
        doc.page_words(8)


def test_golden_has_the_manuals_twelve_steps_in_page_order(golden):
    assert [s.number for s in golden.steps] == list(range(1, 13))
    firsts = [s.source_pages[0] for s in golden.steps]
    assert firsts == sorted(firsts)
    assert golden.steps[4].label == "Step 5" and golden.steps[4].source_pages == [18, 19, 20, 21]


def test_golden_table_counts_are_what_the_printed_lists_show(golden):
    kinds = [e.kind for e in golden.parts_table.entries]
    assert (kinds.count("part"), kinds.count("hardware")) == (30, 15)
    assert golden.parts_table.source_pages == [6, 7]
    assert len({(e.kind, e.code) for e in golden.parts_table.entries}) == len(kinds)


def test_golden_records_why_its_counts_differ_from_the_story(golden):
    assert any("30 part" in q and "15 hardware" in q for q in golden.open_questions)


def test_every_golden_entry_code_is_in_the_text_of_the_list_pages(doc, golden):
    list_text = " ".join(readers.text(doc, page) for page in LIST_PAGES)
    tokens = set(re.split(r"\s+", list_text))
    missing = [e.code for e in golden.parts_table.entries if e.code not in tokens]
    assert missing == []


def test_letter_suffixed_hardware_codes_are_joined_in_the_page_6_text(doc):
    tokens = set(readers.text(doc, 6).split())
    assert {"66183L", "66183R"} <= tokens


def _printed_quantities(doc):
    """Pairs each code on the list pages with the nearest X<n> word below it in the same column."""
    found = {}
    for page in LIST_PAGES:
        words = readers.words(doc, page)
        quantities = [w for w in words if re.fullmatch(r"X\d+", w.text)]
        for word in words:
            if not re.fullmatch(r"\d{4,5}[LR]?", word.text):
                continue
            below = [q for q in quantities if 0 < q.top - word.top < 40 and abs(q.x0 - word.x0) < 30]
            if below:
                nearest = min(below, key=lambda q: q.top - word.top)
                found[word.text] = int(nearest.text[1:])
    return found


def test_golden_quantities_match_the_quantity_printed_under_each_code(doc, golden):
    printed = _printed_quantities(doc)
    entries = golden.parts_table.entries
    wrong = {e.code: (e.quantity, printed.get(e.code)) for e in entries if printed.get(e.code) != e.quantity}
    assert wrong == {}


def test_every_step_cites_pages_inside_the_manual_and_none_cite_the_lists(golden):
    for step in golden.steps:
        assert step.source_pages
        assert all(8 <= p <= 39 for p in step.source_pages)
