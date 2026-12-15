# ABOUTME: Pins which replies confirm or discard a pending Crudobot receipt preview, when it expires, and when a parse is too empty to preview.
# ABOUTME: Pure helpers only, through the unit `crudobot` fixture; fixed aware datetimes, no wall clock.
from datetime import date, datetime, timedelta, timezone

import pytest

CREATED = datetime(2031, 1, 15, 15, 0, tzinfo=timezone.utc)


def _session(created_at):
    return {
        "project": {"id": 1, "project_name": "Test Receipt Job"},
        "customer_name": "Fake Customer",
        "parsed": {"items": []},
        "filename": "r.pdf",
        "sha256": "0" * 64,
        "created_at": created_at,
    }


@pytest.mark.parametrize("text", ["save", "SAVE", "  Save  "])
def test_save_word_saves(crudobot, text):
    assert crudobot.receipt_confirmation_action(text) == "save"


@pytest.mark.parametrize("text", ["cancel", "CANCEL", "discard"])
def test_cancel_words_cancel(crudobot, text):
    assert crudobot.receipt_confirmation_action(text) == "cancel"


@pytest.mark.parametrize("text", ["yes", "1", "confirm", "no", "stop", "ok", "save it", ""])
def test_ambiguous_replies_do_nothing(crudobot, text):
    assert crudobot.receipt_confirmation_action(text) is None


def test_session_expires_after_ttl(crudobot):
    session = _session(CREATED)

    assert not crudobot.receipt_session_expired(session, CREATED + timedelta(minutes=9, seconds=59))
    assert crudobot.receipt_session_expired(session, CREATED + timedelta(minutes=10))


def test_prune_drops_only_expired_sessions(crudobot):
    now = CREATED + timedelta(minutes=11)
    stale = crudobot.receipt_session_key(1, 2)
    fresh = crudobot.receipt_session_key(3, 2)
    sessions = {stale: _session(CREATED), fresh: _session(now - timedelta(minutes=1))}

    crudobot.prune_expired_receipt_sessions(sessions, now)

    assert list(sessions) == [fresh]


def test_preview_mentions_expiry_and_channel(crudobot):
    preview = crudobot.format_receipt_preview(
        {"project_name": "Test Receipt Job"}, "Fake Customer",
        {"vendor": "Fake Hardware Supply", "items": []}, "r.pdf", date(2031, 1, 15),
    )
    save_line, cancel_line = preview.splitlines()[-2:]

    assert "SAVE" in save_line and "in this channel" in save_line
    assert "CANCEL" in cancel_line and "10 minutes" in cancel_line


def _date_line(crudobot, parsed):
    preview = crudobot.format_receipt_preview(
        {"project_name": "Test Receipt Job"}, "Fake Customer",
        {"vendor": "Fake Hardware Supply", "items": [], **parsed}, "r.pdf", date(2031, 1, 15),
    )
    return next(line for line in preview.splitlines() if line.startswith("Date:"))


def test_preview_shows_receipt_date(crudobot):
    assert _date_line(crudobot, {"transaction_date": "2031-01-02"}) == "Date: 2031-01-02"


@pytest.mark.parametrize("parsed", [{}, {"transaction_date": None}, {"transaction_date": ""}])
def test_undated_preview_names_the_date_save_will_use(crudobot, parsed):
    # Bug #305: an undated receipt is saved with the local day, so the preview must say so.
    line = _date_line(crudobot, parsed)

    assert "2031-01-15" in line and "no date" in line
    assert "unknown" not in line


def test_receipt_with_no_items_and_zero_total_is_unreadable(crudobot):
    parsed = crudobot.clean_receipt_payload({"vendor": None, "items": [], "total": 0})

    assert not crudobot.receipt_has_usable_data(parsed)


@pytest.mark.parametrize("parsed", [
    {"items": [], "total": 12.5},
    {"items": [{"description": "wire nuts", "quantity": 1, "line_total": 0}], "total": 0},
])
def test_receipt_with_items_or_a_total_is_usable(crudobot, parsed):
    assert crudobot.receipt_has_usable_data(crudobot.clean_receipt_payload(parsed))
