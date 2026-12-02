# ABOUTME: Pins Chismebot's relative follow-up and callback dates to the business-local (Chicago) date.
# ABOUTME: Patches chismebot.local_today, so the host clock and its time zone never matter.
from datetime import date

import pytest

LOCAL_TODAY = date(2026, 12, 2)


@pytest.fixture
def chisme(chismebot, monkeypatch):
    monkeypatch.setattr(chismebot, "local_today", lambda: LOCAL_TODAY)
    return chismebot


def test_followup_option_1_is_tomorrow_in_chicago(chisme):
    assert chisme.parse_followup_response("1") == "2026-12-03"
    assert chisme.parse_followup_response("tomorrow") == "2026-12-03"


def test_followup_options_2_and_3(chisme):
    assert chisme.parse_followup_response("2") == "2026-12-09"
    assert chisme.parse_followup_response("3") == "2026-12-16"


def test_extract_followup_date_relative_words(chisme):
    assert chisme.extract_followup_date("call back tomorrow") == "2026-12-03"
    assert chisme.extract_followup_date("try again next week") == "2026-12-09"


def test_today_date_uses_local_today(chisme):
    assert chisme.today_date() == "2026-12-02"
