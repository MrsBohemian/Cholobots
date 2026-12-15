# ABOUTME: Unit tests for Guardabot's argument parsing and row choice (bug #56).
# ABOUTME: Quoted multi-word values, shelf-cell locations, confirm:, and acting on exactly one inventory row.
import pytest


def test_get_arg_reads_quoted_multi_word_value(guardabot):
    text = 'drill bits qty:2 category:"power tools" unit:"box of 10"'
    assert guardabot.get_arg(text, "category") == "power tools"
    assert guardabot.get_arg(text, "unit") == "box of 10"


def test_get_arg_reads_single_word_value(guardabot):
    assert guardabot.get_arg("wire nuts unit:each", "unit") == "each"


def test_remove_arg_tokens_drops_quoted_values_and_confirm(guardabot):
    text = 'drill qty:2 category:"power tools" bits confirm:yes'
    assert guardabot.remove_arg_tokens(text) == "drill bits"


@pytest.mark.parametrize(("text", "expected"), [
    ("wire nuts loc:e2", "E2"),
    ("wire nuts location:A5", "A5"),
    ("wire nuts", ""),
    ("wire nuts loc:F9", None),
    ("wire nuts loc:garage", None),
])
def test_parse_location_accepts_only_shelf_cells(guardabot, text, expected):
    assert guardabot.parse_location(text, "loc", "location") == expected


@pytest.mark.parametrize(("text", "expected"), [
    ("wire nuts confirm:yes", True),
    ("wire nuts confirm:SI", True),
    ("wire nuts confirm:no", False),
    ("wire nuts", False),
])
def test_is_confirmed(guardabot, text, expected):
    assert guardabot.is_confirmed(text) is expected


def _row(name, location="A1"):
    return {"id": name + location, "item_name": name, "location": location, "quantity": 1}


def test_pick_prefers_exact_name_over_substring_matches(guardabot):
    rows = [_row("finish nails"), _row("Nail"), _row("nail gun")]
    row, candidates = guardabot.pick_inventory_row(rows, "nail")
    assert row is not None and row["item_name"] == "Nail"
    assert candidates == [row]


def test_pick_takes_a_single_substring_match(guardabot):
    row, _ = guardabot.pick_inventory_row([_row("conduit straps")], "conduit")
    assert row is not None and row["item_name"] == "conduit straps"


def test_pick_refuses_to_choose_between_several_matches(guardabot):
    rows = [_row("finish nails"), _row("nail gun")]
    row, candidates = guardabot.pick_inventory_row(rows, "nail")
    assert row is None
    assert candidates == rows


def test_pick_refuses_same_name_at_two_locations(guardabot):
    rows = [_row("nails", "A1"), _row("nails", "B2")]
    row, candidates = guardabot.pick_inventory_row(rows, "nails")
    assert row is None
    assert len(candidates) == 2


def test_pick_with_no_rows(guardabot):
    assert guardabot.pick_inventory_row([], "nails") == (None, [])
