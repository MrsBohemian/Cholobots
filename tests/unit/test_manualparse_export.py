# ABOUTME: Tests export: task lines from an edited punchlist.md, Discord chunking and the parse_punch_list round trip.
# ABOUTME: The crudobot module is imported only through the conftest fixture, never at top level.
from pathlib import Path

import pytest

from tools.manualparse.__main__ import main
from tools.manualparse.draft import load_draft
from tools.manualparse.export import ExportError, paste_chunks, task_lines
from tools.manualparse.write import DEFAULT_TEMPLATE, load_opening, render_punchlist

FIXTURE_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "manualparse" / "lchp108"


def _doc(tasks: str) -> str:
    return f"# Punch list: X\n\nintro\n\n## Tasks\n\n{tasks}\n\n## Parts\n\n| a | b |\n"


def test_task_lines_takes_only_the_tasks_section_and_drops_blanks():
    assert task_lines(_doc("One\n\n\nTwo\n")) == ["One", "Two"]


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("- Item", "Item"),
        ("* Item", "Item"),
        ("- [ ] Item", "Item"),
        ("- [x] Item", "Item"),
        ("- [X] Item", "Item"),
        ("1. Item", "Item"),
        ("12. Item", "Item"),
        ("  Item  ", "Item"),
        ("Step 5: Wall Panels (pp. 18–21)", "Step 5: Wall Panels (pp. 18–21)"),
    ],
)
def test_task_lines_strips_list_markers(raw, expected):
    assert task_lines(_doc(raw)) == [expected]


def test_task_lines_without_a_tasks_heading_is_an_error():
    with pytest.raises(ExportError):
        task_lines("# Punch list\n\nnothing here\n")


def test_task_lines_runs_to_end_when_no_later_heading():
    assert task_lines("## Tasks\n\nA\nB\n") == ["A", "B"]


def test_paste_chunks_single_chunk_when_short():
    assert paste_chunks(["a", "b"]) == ["a\nb"]


def test_paste_chunks_splits_at_line_boundaries_under_the_limit():
    lines = ["x" * 600] * 7
    chunks = paste_chunks(lines, limit=1900)
    assert len(chunks) > 1
    assert all(len(chunk) <= 1900 for chunk in chunks)
    assert "\n".join(chunks).split("\n") == lines


def test_paste_chunks_line_over_limit_is_an_error():
    with pytest.raises(ExportError):
        paste_chunks(["y" * 1901])


def test_paste_chunks_exactly_at_limit_is_one_chunk():
    assert paste_chunks(["z" * 1900]) == ["z" * 1900]


def test_round_trip_through_parse_punch_list(crudobot):
    golden = load_draft(FIXTURE_DIR / "golden.json")
    opening = load_opening(DEFAULT_TEMPLATE)
    lines = task_lines(render_punchlist(golden, opening))
    parsed = crudobot.parse_punch_list("\n".join(lines))
    assert parsed == lines
    assert len(parsed) == 18
    assert parsed[0] == "Check access to site"
    assert parsed[6] == "Step 1: Floor Frame (pp. 8–11)"


def test_round_trip_keeps_names_with_commas(crudobot):
    golden = load_draft(FIXTURE_DIR / "golden.json")
    first = golden.steps[0].model_copy(update={"title": "Floor, Frame and Base"})
    draft = golden.model_copy(update={"steps": [first, *golden.steps[1:]]})
    lines = task_lines(render_punchlist(draft, load_opening(DEFAULT_TEMPLATE)))
    assert "Step 1: Floor, Frame and Base (pp. 8–11)" in crudobot.parse_punch_list("\n".join(lines))


def test_cli_export_prints_heading_and_lines(tmp_path, capsys):
    punchlist = tmp_path / "punchlist.md"
    punchlist.write_text(_doc("- One\n- Two"))
    assert main(["export", str(punchlist)]) == 0
    out = capsys.readouterr().out
    assert "Paste into !crudoproject when it asks What is left to do?" in out
    assert "One\nTwo" in out
    assert "- One" not in out


def test_cli_export_second_chunk_heading(tmp_path, capsys):
    punchlist = tmp_path / "punchlist.md"
    punchlist.write_text(_doc("\n".join("t" * 500 for _ in range(8))))
    assert main(["export", str(punchlist)]) == 0
    assert "Then open the job and choose 1. Add punch-list items" in capsys.readouterr().out


def test_cli_export_over_long_line_exits_two(tmp_path, capsys):
    punchlist = tmp_path / "punchlist.md"
    punchlist.write_text(_doc("q" * 2000))
    assert main(["export", str(punchlist)]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.startswith("manualparse:")
