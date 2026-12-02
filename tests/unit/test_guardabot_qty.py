# ABOUTME: Unit tests for Guardabot's qty: parser, which must reject text that is not a finite number.
# ABOUTME: Non-finite quantities (nan, inf, overflow) used to reach the inventory writes and delete stock (bug #241).
import pytest


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("wire nuts qty:10", 10.0),
        ("wire nuts qty:2.5 loc:A1", 2.5),
        ("wire nuts QTY:3", 3.0),
    ],
)
def test_parse_qty_reads_number(guardabot, text, expected):
    assert guardabot.parse_qty(text) == expected


def test_parse_qty_defaults_to_one(guardabot):
    assert guardabot.parse_qty("wire nuts loc:A1") == 1.0


@pytest.mark.parametrize("value", ["nan", "NaN", "inf", "-inf", "infinity", "1e400"])
def test_parse_qty_rejects_non_finite(guardabot, value):
    with pytest.raises(ValueError):
        guardabot.parse_qty(f"wire nuts qty:{value}")


def test_parse_qty_rejects_non_number(guardabot):
    with pytest.raises(ValueError):
        guardabot.parse_qty("wire nuts qty:abc")
