# ABOUTME: Pins day_to_iso: a weekday name resolves inside the week starting at week_start, not after today.
# ABOUTME: Bug #380: "Monday" typed on a Wednesday used to land on next Monday. No Supabase.
from datetime import datetime

import pytest

WEEK_START = "2031-01-13"  # a Monday
WEDNESDAY = datetime(2031, 1, 15, 10, 0)


@pytest.fixture
def on_wednesday(metichebot, monkeypatch):
    monkeypatch.setattr(metichebot, "local_now", lambda: WEDNESDAY.replace(tzinfo=metichebot.LOCAL_TZ))


@pytest.mark.parametrize(
    ("day_name", "expected"),
    [("Monday", "2031-01-13"), ("wednesday", "2031-01-15"), ("Sunday", "2031-01-19")],
)
def test_day_to_iso_resolves_within_given_week(metichebot, on_wednesday, day_name, expected):
    assert metichebot.day_to_iso(day_name, WEEK_START) == expected


def test_day_to_iso_defaults_to_the_current_week(metichebot, on_wednesday):
    assert metichebot.day_to_iso("monday") == "2031-01-13"


def test_parse_schedule_block_places_days_in_the_planned_week(metichebot, on_wednesday):
    parsed = metichebot.parse_schedule_block("Monday: demo\nSunday: rest", WEEK_START)

    assert parsed == {
        "2031-01-13": [{"text": "demo", "done": False}],
        "2031-01-19": [{"text": "rest", "done": False}],
    }
