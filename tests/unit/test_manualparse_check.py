# ABOUTME: Tests check, the deterministic gate: each rule fires on a bad draft and stays quiet on a good one.
# ABOUTME: Uses hand-written page JSON in tmp_path plus the committed LCHP108 fixtures; no PDF and no model.
import json
from pathlib import Path

import pytest

from tests.unit.manualparse_pdf import TextRun, build_pdf
from tools.manualparse.__main__ import main
from tools.manualparse.check import check
from tools.manualparse.document import FixtureDocument, PageOutOfRange, Word
from tools.manualparse.draft import Draft, load_draft, save_draft

FIXTURE_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "manualparse" / "lchp108"


def _write_page(directory: Path, page: int, text: str) -> None:
    words = [
        {"text": token, "x0": 10.0 + 40 * i, "x1": 40.0 + 40 * i, "top": 10.0 + 20 * line, "bottom": 20.0 + 20 * line}
        for line, row in enumerate(text.splitlines())
        for i, token in enumerate(row.split())
    ]
    record = {
        "page": page,
        "width": 600.0,
        "height": 800.0,
        "text": text,
        "raw_text": text,
        "words": words,
        "tables": [],
        "images": 0,
    }
    (directory / f"p{page:03d}.json").write_text(json.dumps(record))


@pytest.fixture
def doc(tmp_path):
    _write_page(tmp_path, 1, "PARTS LIST\n11956 BASE\n12068 PANEL\n65103 SCREW")
    _write_page(tmp_path, 2, "STEP 1\n11956 12068 (x2)")
    _write_page(tmp_path, 3, "STEP 2\n12068 and 65103.")
    _write_page(tmp_path, 4, "NOTES")
    _write_page(tmp_path, 5, "")
    return FixtureDocument(tmp_path)


def make_draft(**overrides) -> Draft:
    data = {
        "manual_title": "Test",
        "steps": [
            {
                "label": "Step 1",
                "number": 1,
                "title": "Base",
                "task": "Build the base",
                "source_pages": [2],
                "parts": [{"code": "11956", "quantity": 1}, {"code": "12068", "quantity": 1}],
            },
            {
                "label": "Step 2",
                "number": 2,
                "title": "Panels",
                "task": "Hang panels",
                "source_pages": [3, 4],
                "parts": [{"code": "12068", "quantity": 1}],
                "hardware": [{"code": "65103", "quantity": 99}],
            },
        ],
        "parts_table": {
            "source_pages": [1],
            "entries": [
                {"code": "11956", "name": "Base", "quantity": 1, "kind": "part"},
                {"code": "12068", "name": "Panel", "quantity": 2, "kind": "part"},
                {"code": "65103", "name": "Screw", "quantity": 152, "kind": "hardware"},
            ],
        },
    }
    data.update(overrides)
    return Draft.model_validate(data)


def rules(report, severity=None):
    return sorted(f.rule for f in report.findings if severity in (None, f.severity))


def test_clean_draft_passes_with_no_findings(doc):
    report = check(doc, make_draft())
    assert report.passed
    assert report.findings == []
    assert report.draft_hash == make_draft().canonical_hash()


def test_step_without_page_is_an_error(doc):
    draft = make_draft()
    draft.steps[0].source_pages = []
    report = check(doc, draft)
    assert not report.passed
    finding = next(f for f in report.findings if f.rule == "step_without_page")
    assert (finding.severity, finding.step) == ("error", "Step 1")


def test_page_out_of_range_is_an_error_and_does_not_crash(doc):
    draft = make_draft()
    draft.steps[1].source_pages = [3, 99]
    report = check(doc, draft)
    finding = next(f for f in report.findings if f.rule == "page_out_of_range")
    assert (finding.severity, finding.page, finding.step) == ("error", 99, "Step 2")
    assert not report.passed


def test_parts_table_page_out_of_range_is_an_error(doc):
    draft = make_draft()
    draft.parts_table.source_pages = [1, 42]
    finding = next(f for f in check(doc, draft).findings if f.rule == "page_out_of_range")
    assert (finding.page, finding.step) == (42, None)


def test_code_not_on_page_flags_a_typo_in_a_step(doc):
    draft = make_draft()
    draft.steps[0].parts[0].code = "11965"
    report = check(doc, draft)
    finding = next(f for f in report.findings if f.rule == "code_not_on_page" and f.step == "Step 1")
    assert (finding.severity, finding.code) == ("error", "11965")


def test_code_on_any_cited_page_is_accepted(doc):
    draft = make_draft()
    draft.steps[1].parts[0].code = "12068"
    assert "code_not_on_page" not in rules(check(doc, draft))


def test_hardware_code_not_on_cited_page_is_an_error(doc):
    draft = make_draft()
    draft.steps[1].source_pages = [4]
    report = check(doc, draft)
    assert any(f.rule == "code_not_on_page" and f.code == "65103" for f in report.findings)


def test_code_not_on_parts_table_page_is_an_error(doc):
    draft = make_draft()
    draft.parts_table.entries[1].code = "12086"
    report = check(doc, draft)
    assert any(f.rule == "code_not_on_page" and f.code == "12086" and f.step is None for f in report.findings)


def test_token_match_is_whole_token_and_case_insensitive(doc, tmp_path):
    _write_page(tmp_path, 3, "STEP 2\n120680 and 65103l")
    doc = FixtureDocument(tmp_path)
    draft = make_draft()
    draft.steps[1].parts[0].code = "12068"
    draft.steps[1].hardware[0].code = "65103L"
    found = [f.code for f in check(doc, draft).findings if f.rule == "code_not_on_page" and f.step == "Step 2"]
    assert found == ["12068"]


def test_punctuation_around_a_code_is_ignored(doc):
    draft = make_draft()
    draft.steps[1].hardware[0].code = "65103"
    assert [f for f in check(doc, draft).findings if f.rule == "code_not_on_page"] == []


def test_part_not_in_table_is_an_error(doc):
    draft = make_draft()
    draft.steps[0].parts.append(draft.steps[0].parts[0].model_copy(update={"code": "65103", "quantity": None}))
    draft.parts_table.entries = [e for e in draft.parts_table.entries if e.code != "11956"]
    report = check(doc, draft)
    finding = next(f for f in report.findings if f.rule == "part_not_in_table")
    assert (finding.severity, finding.code, finding.step) == ("error", "11956", "Step 1")


def test_hardware_used_in_a_step_must_be_in_the_table(doc):
    draft = make_draft()
    draft.parts_table.entries = [e for e in draft.parts_table.entries if e.code != "65103"]
    assert any(f.rule == "part_not_in_table" and f.code == "65103" for f in check(doc, draft).findings)


def test_quantity_mismatch_when_steps_do_not_sum_to_the_table(doc):
    draft = make_draft()
    draft.steps[1].parts[0].quantity = 2
    report = check(doc, draft)
    finding = next(f for f in report.findings if f.rule == "quantity_mismatch")
    assert (finding.severity, finding.code) == ("error", "12068")
    assert "3" in finding.message and "2" in finding.message


def test_quantities_summing_to_the_table_pass(doc):
    assert "quantity_mismatch" not in rules(check(doc, make_draft()))


def test_hardware_quantity_mismatch_produces_nothing(doc):
    draft = make_draft()
    draft.steps[1].hardware[0].quantity = 1
    report = check(doc, draft)
    assert report.findings == []


def test_unused_part_is_not_a_quantity_mismatch(doc):
    draft = make_draft()
    draft.steps[0].parts = draft.steps[0].parts[:1]
    draft.steps[1].parts = []
    assert "quantity_mismatch" not in rules(check(doc, draft))


def test_quantity_missing_is_a_warning_and_skips_the_sum(doc):
    draft = make_draft()
    draft.steps[1].parts[0].quantity = None
    report = check(doc, draft)
    assert rules(report) == ["quantity_missing"]
    finding = report.findings[0]
    assert (finding.severity, finding.code, finding.step) == ("warning", "12068", "Step 2")
    assert report.passed


def test_hardware_without_a_quantity_is_not_flagged(doc):
    draft = make_draft()
    draft.steps[1].hardware[0].quantity = None
    assert check(doc, draft).findings == []


def test_page_not_covered_is_a_warning_for_pages_with_text_only(doc):
    draft = make_draft()
    draft.steps[1].source_pages = [3]
    report = check(doc, draft)
    finding = next(f for f in report.findings if f.rule == "page_not_covered")
    assert (finding.severity, finding.page) == ("warning", 4)
    assert [f.page for f in report.findings if f.rule == "page_not_covered"] == [4]
    assert report.passed


def test_step_number_gap_and_repeat_are_warnings(doc):
    draft = make_draft()
    draft.steps[1].number = 4
    assert [f.rule for f in check(doc, draft).findings] == ["step_number_gap"]
    draft.steps[1].number = 1
    findings = check(doc, draft).findings
    assert [f.rule for f in findings] == ["step_number_gap"]
    assert findings[0].severity == "warning"


def test_steps_without_a_number_are_ignored_by_the_gap_rule(doc):
    draft = make_draft()
    draft.steps[1].number = None
    assert check(doc, draft).findings == []


def test_passed_is_false_exactly_when_an_error_exists(doc):
    draft = make_draft()
    draft.steps[1].number = 4
    assert check(doc, draft).passed
    draft.steps[0].parts[0].code = "00000"
    assert not check(doc, draft).passed


def test_golden_table_codes_are_all_on_the_printed_list_pages():
    golden = load_draft(FIXTURE_DIR / "golden.json")

    class Sparse:
        """The three committed pages, with every other page present but empty."""

        def __init__(self) -> None:
            self.inner = FixtureDocument(FIXTURE_DIR)
            self.page_count = self.inner.page_count
            self.sha256 = self.inner.sha256

        def page_words(self, n: int) -> list[Word]:
            try:
                return self.inner.page_words(n)
            except PageOutOfRange:
                return []

        def page_raw_text(self, n: int) -> str:
            return ""

        def page_tables(self, n: int):
            return []

        def page_image_count(self, n: int) -> int:
            return 0

        def page_size(self, n: int) -> tuple[float, float]:
            return (0.0, 0.0)

    covered = golden.model_copy(update={"steps": [golden.steps[4].model_copy(update={"source_pages": [18]})]})
    report = check(Sparse(), covered)
    errors = [f for f in report.findings if f.severity == "error"]
    assert errors == []
    assert report.passed


def test_cli_exit_codes_and_report_json(tmp_path, capsys):
    pages = [
        ["PARTS LIST", "11956 BASE", "12068 PANEL", "65103 SCREW"],
        ["STEP 1", "11956 12068"],
        ["STEP 2", "12068 65103"],
        ["NOTES"],
        [],
    ]
    # Each token is its own run, far apart, so the digit-join normaliser never merges neighbouring codes.
    runs = [
        [TextRun(40 + 100 * j, 740 - 20 * i, token) for i, row in enumerate(rows) for j, token in enumerate(row.split())]
        for rows in pages
    ]
    pdf = tmp_path / "synthetic.pdf"
    pdf.write_bytes(build_pdf(runs))

    good = tmp_path / "good.json"
    save_draft(make_draft(), good)
    assert main(["check", str(pdf), str(good)]) == 0
    assert json.loads(capsys.readouterr().out)["passed"] is True

    bad = make_draft()
    bad.steps[0].parts[0].code = "00000"
    bad_path = tmp_path / "bad.yaml"
    bad_path.write_text(json.dumps(bad.model_dump(mode="json")))
    assert main(["check", str(pdf), str(bad_path)]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["passed"] is False
    assert out["findings"][0]["rule"] == "code_not_on_page"
