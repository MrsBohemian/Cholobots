# ABOUTME: Tests the manualparse draft schema, its page ordering and hash, and the JSON/YAML loader.
# ABOUTME: Pure data; no PDF is read.
import json

import pytest
import yaml

from tools.manualparse.draft import Draft, DraftError, draft_json_schema, load_draft, save_draft


def step(label, pages, **extra):
    return {"label": label, "number": None, "title": label, "task": f"Do {label}", "source_pages": pages, **extra}


def draft_data(**overrides):
    data = {
        "manual_title": "Test Shed",
        "steps": [step("Step 2", [9, 8, 8]), step("Step 1", [5])],
        "parts_table": {
            "source_pages": [3, 2],
            "entries": [
                {"code": " 65103 ", "name": "Wall panel", "quantity": 4, "kind": "part"},
                {"code": "100", "name": "Screw", "quantity": 12, "kind": "hardware"},
            ],
        },
    }
    data.update(overrides)
    return data


def test_valid_draft_loads_and_strips_codes():
    draft = Draft.model_validate(draft_data())
    assert draft.parts_table.entries[0].code == "65103"
    assert draft.open_questions == []


def test_extra_field_is_rejected():
    with pytest.raises(ValueError):
        Draft.model_validate(draft_data(surprise=1))
    bad = draft_data()
    bad["steps"][0]["extra"] = "x"
    with pytest.raises(ValueError):
        Draft.model_validate(bad)


def test_negative_quantity_is_rejected():
    bad = draft_data()
    bad["parts_table"]["entries"][0]["quantity"] = -1
    with pytest.raises(ValueError):
        Draft.model_validate(bad)
    bad = draft_data()
    bad["steps"][0]["parts"] = [{"code": "1", "quantity": -2}]
    with pytest.raises(ValueError):
        Draft.model_validate(bad)


def test_page_zero_is_rejected():
    with pytest.raises(ValueError):
        Draft.model_validate(draft_data(steps=[step("Step 1", [0])]))
    bad = draft_data()
    bad["parts_table"]["source_pages"] = [0]
    with pytest.raises(ValueError):
        Draft.model_validate(bad)


def test_empty_source_pages_is_allowed_for_check_to_report():
    draft = Draft.model_validate(draft_data(steps=[step("Step 1", [])]))
    assert draft.steps[0].source_pages == []


def test_ordered_sorts_steps_by_first_page_and_dedups_pages():
    draft = Draft.model_validate(
        draft_data(steps=[step("Late", [20, 18]), step("NoPages", []), step("Early", [4, 4, 3]), step("NoPages2", [])])
    ).ordered()
    assert [s.label for s in draft.steps] == ["Early", "Late", "NoPages", "NoPages2"]
    assert draft.steps[0].source_pages == [3, 4]
    assert draft.steps[1].source_pages == [18, 20]
    assert draft.parts_table.source_pages == [2, 3]


def test_ordered_keeps_table_entries_in_printed_order():
    draft = Draft.model_validate(draft_data()).ordered()
    assert [e.code for e in draft.parts_table.entries] == ["65103", "100"]


def test_json_and_yaml_forms_load_equal(tmp_path):
    data = draft_data()
    (tmp_path / "d.json").write_text(json.dumps(data))
    (tmp_path / "d.yaml").write_text(yaml.safe_dump(data))
    (tmp_path / "d.yml").write_text(yaml.safe_dump(data))
    loaded = [load_draft(tmp_path / n) for n in ("d.json", "d.yaml", "d.yml")]
    assert loaded[0] == loaded[1] == loaded[2]


def test_save_draft_round_trips(tmp_path):
    draft = Draft.model_validate(draft_data())
    save_draft(draft, tmp_path / "out.json")
    assert load_draft(tmp_path / "out.json") == draft


def test_load_draft_turns_validation_failure_into_draft_error(tmp_path):
    path = tmp_path / "bad.json"
    path.write_text(json.dumps(draft_data(surprise=1)))
    with pytest.raises(DraftError, match="surprise"):
        load_draft(path)


def test_load_draft_reports_unreadable_and_unknown_files(tmp_path):
    (tmp_path / "broken.json").write_text("{nope")
    with pytest.raises(DraftError):
        load_draft(tmp_path / "broken.json")
    (tmp_path / "d.txt").write_text("{}")
    with pytest.raises(DraftError, match="json, .yaml"):
        load_draft(tmp_path / "d.txt")
    with pytest.raises(DraftError):
        load_draft(tmp_path / "missing.json")


def test_canonical_hash_ignores_key_order_and_tracks_quantity():
    data = draft_data()
    reordered = dict(reversed(list(data.items())))
    assert Draft.model_validate(data).canonical_hash() == Draft.model_validate(reordered).canonical_hash()
    changed = draft_data()
    changed["parts_table"]["entries"][0]["quantity"] = 5
    assert Draft.model_validate(data).canonical_hash() != Draft.model_validate(changed).canonical_hash()


def test_schema_requires_steps_and_parts_table():
    schema = draft_json_schema()
    required = schema["required"]
    properties = schema["properties"]
    assert isinstance(required, list)
    assert isinstance(properties, dict)
    assert {"steps", "parts_table"} <= set(required)
    assert "steps" in properties
