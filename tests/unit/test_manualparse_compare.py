# ABOUTME: Tests compare: a draft scored against the hand-made golden, in the cases the live evaluation will hit.
# ABOUTME: Pure data over Draft values; no PDF and no model.
import json

from tools.manualparse.__main__ import main
from tools.manualparse.compare import compare
from tools.manualparse.draft import Draft, TableEntry, save_draft


def golden():
    steps = [
        {
            "label": f"Step {n}",
            "number": n,
            "title": f"Title {n}",
            "task": f"Do {n}",
            "source_pages": [8 + 2 * n, 9 + 2 * n],
        }
        for n in range(1, 4)
    ]
    entries = [
        {"code": "11956", "name": "", "quantity": 1, "kind": "part"},
        {"code": "12068", "name": "", "quantity": 4, "kind": "part"},
        {"code": "65103", "name": "", "quantity": 152, "kind": "hardware"},
    ]
    return Draft.model_validate(
        {
            "manual_title": "Test",
            "steps": steps,
            "parts_table": {"source_pages": [6, 7], "entries": entries},
        }
    )


def test_golden_against_itself_is_a_perfect_match():
    result = compare(golden(), golden())
    assert result.matches
    assert (result.steps_expected, result.steps_got) == (3, 3)
    assert result.missing_steps == [] and result.extra_steps == []
    assert result.step_differences == []
    assert result.missing_entries == [] and result.extra_entries == []
    assert result.quantity_differences == []


def test_missing_step_is_reported_by_its_number():
    draft = golden()
    draft = draft.model_copy(update={"steps": [s for s in draft.steps if s.number != 2]})
    result = compare(draft, golden())
    assert not result.matches
    assert result.missing_steps == ["2"]
    assert (result.steps_expected, result.steps_got) == (3, 2)


def test_extra_step_is_reported():
    draft = golden()
    extra = draft.steps[0].model_copy(update={"label": "Step 9", "number": 9, "source_pages": [30]})
    draft = draft.model_copy(update={"steps": [*draft.steps, extra]})
    assert compare(draft, golden()).extra_steps == ["9"]


def test_changed_quantity_reports_code_expected_and_got():
    draft = golden()
    entries = [e.model_copy(update={"quantity": 5}) if e.code == "12068" else e for e in draft.parts_table.entries]
    draft = draft.model_copy(update={"parts_table": draft.parts_table.model_copy(update={"entries": entries})})
    (difference,) = compare(draft, golden()).quantity_differences
    assert (difference.code, difference.kind, difference.expected, difference.got) == ("12068", "part", 4, 5)


def test_missing_and_extra_entries_are_reported():
    draft = golden()
    entries = [e for e in draft.parts_table.entries if e.code != "65103"]
    entries.append(TableEntry(code="99999", name="", quantity=1, kind="part"))
    draft = draft.model_copy(update={"parts_table": draft.parts_table.model_copy(update={"entries": entries})})
    result = compare(draft, golden())
    assert [(e.kind, e.code) for e in result.missing_entries] == [("hardware", "65103")]
    assert [(e.kind, e.code) for e in result.extra_entries] == [("part", "99999")]


def test_same_code_as_part_and_as_hardware_are_different_entries():
    draft = golden()
    entries = [e.model_copy(update={"kind": "hardware"}) if e.code == "11956" else e for e in draft.parts_table.entries]
    draft = draft.model_copy(update={"parts_table": draft.parts_table.model_copy(update={"entries": entries})})
    result = compare(draft, golden())
    assert [(e.kind, e.code) for e in result.missing_entries] == [("part", "11956")]
    assert [(e.kind, e.code) for e in result.extra_entries] == [("hardware", "11956")]


def test_step_with_different_pages_reports_both_ranges():
    draft = golden()
    steps = [s.model_copy(update={"source_pages": [10, 11, 12]}) if s.number == 1 else s for s in draft.steps]
    draft = draft.model_copy(update={"steps": steps})
    (difference,) = compare(draft, golden()).step_differences
    assert difference.step == "1"
    assert difference.expected_pages == [10, 11]
    assert difference.got_pages == [10, 11, 12]


def test_label_difference_is_reported_but_case_and_spacing_are_not():
    draft = golden()
    steps = [
        s.model_copy(update={"label": " STEP 1 "}) if s.number == 1 else s.model_copy(update={"label": "Stage 2"})
        for s in draft.steps[:2]
    ] + draft.steps[2:]
    differences = compare(draft.model_copy(update={"steps": steps}), golden()).step_differences
    assert [(d.step, d.expected_label, d.got_label) for d in differences] == [("2", "Step 2", "Stage 2")]


def test_steps_without_a_number_match_by_label():
    base = golden()
    numberless = base.model_copy(update={"steps": [s.model_copy(update={"number": None}) for s in base.steps]})
    result = compare(numberless, numberless)
    assert result.matches
    assert compare(numberless, base).missing_steps == ["1", "2", "3"]


def test_compare_cli_prints_json_and_exits_zero_on_a_mismatch(tmp_path, capsys):
    draft = golden()
    draft = draft.model_copy(update={"steps": draft.steps[:2]})
    draft_path, golden_path = tmp_path / "draft.json", tmp_path / "golden.json"
    save_draft(draft, draft_path)
    save_draft(golden(), golden_path)
    assert main(["compare", str(draft_path), str(golden_path)]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["matches"] is False
    assert report["missing_steps"] == ["3"]


def test_compare_cli_reports_an_unreadable_draft_as_a_usage_error(tmp_path, capsys):
    missing = tmp_path / "nope.json"
    assert main(["compare", str(missing), str(missing)]) == 2
    assert "manualparse:" in capsys.readouterr().err
