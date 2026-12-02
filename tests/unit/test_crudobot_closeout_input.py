# ABOUTME: Pins the strict amount and date parsers Crudobot closeout uses to re-ask on unreadable replies (bug #8).
# ABOUTME: Imports crudobot through the unit `crudobot` fixture; no network, no Supabase.
import pytest


@pytest.mark.parametrize("raw, expected", [
    ("1250", 1250.0),
    ("$1,250.00", 1250.0),
    ("1250.5", 1250.5),
    (".5", 0.5),
    ("0", 0.0),
    ("  $75  ", 75.0),
])
def test_parse_money_input_reads_plain_and_formatted_amounts(crudobot, raw, expected):
    assert crudobot.parse_money_input(raw) == expected


@pytest.mark.parametrize("raw", [
    "abc", "1,25o", "", "-5", "nan", "inf", "1e3", "12.345", "12345678901", "$", ".",
    "1,25", "12$34", "$$0", "1,2345", "1,000,000,000,000",
])
def test_parse_money_input_rejects_unreadable_text(crudobot, raw):
    assert crudobot.parse_money_input(raw) is None


@pytest.mark.parametrize("raw", ["2031-02-01", "02/01/2031", " 2031-02-01 "])
def test_parse_followup_date_reads_iso_and_us_dates(crudobot, raw):
    assert crudobot.parse_followup_date(raw) == "2031-02-01"


@pytest.mark.parametrize("raw", ["next friday", "2031-02-30", "2031-13-01", "", "skip"])
def test_parse_followup_date_rejects_bad_dates(crudobot, raw):
    assert crudobot.parse_followup_date(raw) is None
