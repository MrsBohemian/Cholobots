# ABOUTME: Tests write: task names, the punchlist.md layout, review.md and the opening-steps template.
# ABOUTME: Uses the committed LCHP108 golden draft; no PDF and no model.
from pathlib import Path

import pytest

from tools.manualparse.__main__ import main
from tools.manualparse.check import CheckReport, Finding
from tools.manualparse.draft import Draft, load_draft
from tools.manualparse.write import (
    DEFAULT_TEMPLATE,
    RunSummary,
    load_opening,
    render_punchlist,
    render_review,
    task_name,
    write,
)

FIXTURE_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "manualparse" / "lchp108"
OPENING = [
    "Check access to site",
    "Check foundation (is it level)",
    "Unboxing",
    "Familiarize with parts",
    "Decide how to stage parts",
    "Sort and stage parts",
]


@pytest.fixture
def golden() -> Draft:
    return load_draft(FIXTURE_DIR / "golden.json")


def _step(golden: Draft, pages: list[int]):
    return golden.steps[0].model_copy(update={"label": "Step 5", "title": "Wall Panels", "source_pages": pages})


@pytest.mark.parametrize(
    "pages, expected",
    [
        ([7], "Step 5: Wall Panels (p. 7)"),
        ([18, 19, 20, 21], "Step 5: Wall Panels (pp. 18–21)"),
        ([18, 19, 21], "Step 5: Wall Panels (pp. 18–19, 21)"),
        ([21, 18, 19, 19], "Step 5: Wall Panels (pp. 18–19, 21)"),
        ([3, 5, 7], "Step 5: Wall Panels (pp. 3, 5, 7)"),
    ],
)
def test_task_name_formats_pages(golden, pages, expected):
    assert task_name(_step(golden, pages)) == expected


def test_task_name_without_pages_has_no_suffix(golden):
    assert task_name(_step(golden, [])) == "Step 5: Wall Panels"


def test_default_template_is_the_six_opening_steps():
    assert load_opening(DEFAULT_TEMPLATE) == OPENING


def test_load_opening_ignores_blank_and_comment_lines(tmp_path):
    template = tmp_path / "t.txt"
    template.write_text("# note\n\nFirst\n  \nSecond\n# more\n")
    assert load_opening(template) == ["First", "Second"]


def _tasks_section(text: str) -> list[str]:
    section = text.split("## Tasks", 1)[1].split("\n## ", 1)[0]
    return [line for line in section.splitlines() if line.strip()]


def test_punchlist_lists_opening_then_one_line_per_step_in_page_order(golden):
    reversed_draft = golden.model_copy(update={"steps": list(reversed(golden.steps))})
    lines = _tasks_section(render_punchlist(reversed_draft, OPENING))
    assert lines[:6] == [f"- {task}" for task in OPENING]
    assert len(lines) == 18
    assert lines[6] == "- Step 1: Floor Frame (pp. 8–11)"
    assert lines[10] == "- Step 5: Wall Panels (pp. 18–21)"
    assert lines[17] == "- Step 12: Anchoring (p. 39)"


def test_punchlist_header_and_tables(golden):
    text = render_punchlist(golden, OPENING)
    assert text.startswith("# Punch list: Arrow 10x8 Steel Shed, Model LCHP108\n")
    assert "Page numbers are the PDF's page numbers." in text
    parts = text.split("## Parts", 1)[1].split("## Hardware", 1)[0]
    hardware = text.split("## Hardware", 1)[1]
    assert "| Code | Part | Qty | Pages |" in parts
    assert "| Code | Hardware | Qty | Pages |" in hardware
    for entry in golden.parts_table.entries:
        target = parts if entry.kind == "part" else hardware
        assert f"| {entry.code} |" in target
        assert f"| {entry.quantity} |" in target
    assert "6–7" in parts


def test_punchlist_table_cells_escape_pipes(golden):
    entry = golden.parts_table.entries[0].model_copy(update={"name": "a|b"})
    table = golden.parts_table.model_copy(update={"entries": [entry]})
    text = render_punchlist(golden.model_copy(update={"parts_table": table}), OPENING)
    assert "a\\|b" in text


def test_review_with_empty_report_says_no_problems(golden):
    text = render_review(golden, CheckReport(passed=True, draft_hash="x"))
    assert "No problems found" in text


def test_review_lists_each_finding_with_code_and_page(golden):
    report = CheckReport(
        passed=False,
        draft_hash="x",
        findings=[
            Finding("code_not_on_page", "error", "Part 65103 isn't printed on page 18, which step 5 cites", "Step 5", "65103", 18),
            Finding("page_not_covered", "warning", "page 40 has text but no step or table cites it", page=40),
            Finding("quantity_mismatch", "warning", "quantities differ", code="12068"),
        ],
    )
    text = render_review(golden, report)
    assert "Part 65103 isn't printed on page 18, which step 5 cites" in text
    assert "page 40 has text" in text
    assert "12068" in text
    assert text.index("code_not_on_page") < text.index("page_not_covered")
    assert "No problems found" not in text


def test_review_lists_open_questions_and_run_summary(golden):
    draft = golden.model_copy(update={"open_questions": ["Is the hinge pin included?"]})
    run = RunSummary(model="anthropic/claude-sonnet-5.5", turns=28, prompt_tokens=1000, completion_tokens=200, cost_usd=0.91)
    text = render_review(draft, None, run)
    assert "Is the hinge pin included?" in text
    assert "anthropic/claude-sonnet-5.5" in text
    assert "28" in text
    assert "0.91" in text


def test_review_run_section_says_when_a_fallback_model_answered(golden):
    run = RunSummary(
        model="openai/gpt-6.1-terra",
        turns=5,
        prompt_tokens=1000,
        completion_tokens=200,
        requested_model="anthropic/claude-sonnet-5.5",
        fallback_models=("openai/gpt-6.1-terra",),
        fallback_turns=3,
    )
    text = render_review(golden, None, run)
    run_section = text[text.index("## Run") :]
    assert (
        "- Fallback: openai/gpt-6.1-terra answered 3 of 5 turns instead of anthropic/claude-sonnet-5.5"
        in run_section
    )


def test_review_run_section_has_no_fallback_line_when_the_requested_model_answered(golden):
    run = RunSummary(
        model="anthropic/claude-sonnet-5.5",
        turns=5,
        prompt_tokens=1000,
        completion_tokens=200,
        requested_model="anthropic/claude-sonnet-5.5",
    )
    assert "Fallback" not in render_review(golden, None, run)


def test_review_without_report_does_not_claim_a_clean_check(golden):
    text = render_review(golden.model_copy(update={"open_questions": []}), None)
    assert "No problems found" not in text
    assert "not run" in text.lower()


def test_write_creates_both_files(golden, tmp_path):
    out = tmp_path / "run"
    write(golden, out)
    assert _tasks_section((out / "punchlist.md").read_text())[:6] == [f"- {task}" for task in OPENING]
    assert (out / "review.md").exists()


def test_write_custom_template_replaces_opening(golden, tmp_path):
    template = tmp_path / "mine.txt"
    template.write_text("Only this\n")
    write(golden, tmp_path / "out", template=template)
    lines = _tasks_section((tmp_path / "out" / "punchlist.md").read_text())
    assert lines[0] == "- Only this"
    assert len(lines) == 13


def test_cli_write_makes_files(tmp_path, capsys):
    out = tmp_path / "o"
    assert main(["write", str(FIXTURE_DIR / "golden.json"), "--out", str(out)]) == 0
    assert (out / "punchlist.md").exists()
    assert (out / "review.md").exists()


def test_cli_write_with_missing_draft_exits_two(tmp_path, capsys):
    assert main(["write", str(tmp_path / "nope.json"), "--out", str(tmp_path)]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.startswith("manualparse:") and "nope.json" in captured.err
