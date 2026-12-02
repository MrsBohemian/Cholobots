# ABOUTME: Pins bots.clock.today(): the America/Chicago calendar date for an aware instant, whatever the host clock says.
# ABOUTME: Covers the UTC evening rollover, daylight saving, and the refusal of naive datetimes.
from datetime import date, datetime, timezone, tzinfo

import pytest

from bots.clock import today


def test_today_is_chicago_date_in_the_evening():
    assert today(datetime(2026, 12, 3, 2, 30, tzinfo=timezone.utc)) == date(2026, 12, 2)


def test_today_after_chicago_midnight():
    assert today(datetime(2026, 12, 3, 6, 30, tzinfo=timezone.utc)) == date(2026, 12, 3)


def test_today_follows_daylight_saving():
    assert today(datetime(2026, 7, 4, 4, 30, tzinfo=timezone.utc)) == date(2026, 7, 3)


def test_today_rejects_naive_datetime():
    with pytest.raises(ValueError):
        today(datetime(2026, 12, 2, 20, 30))


class _NoOffset(tzinfo):
    """A tzinfo whose utcoffset() is None, which makes the datetime naive."""

    def utcoffset(self, dt):
        return None

    def dst(self, dt):
        return None

    def tzname(self, dt):
        return None


def test_today_rejects_tzinfo_without_utc_offset():
    with pytest.raises(ValueError):
        today(datetime(2026, 12, 3, 2, 30, tzinfo=_NoOffset()))
