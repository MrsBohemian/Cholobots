# ABOUTME: Regression test for bug #16: a sent wakeup's sent_at is Chicago wall time, the same clock as wake_time.
# ABOUTME: Sets metichebot's clock through the chicago_clock fixture and runs against the local Supabase stack.
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

pytestmark = pytest.mark.integration

NOW = datetime(2031, 1, 15, 20, 30, tzinfo=ZoneInfo("America/Chicago"))
CHICAGO_WALL_TIME = "2031-01-15T20:30:00"


def test_mark_wakeup_sent_stamps_chicago_wall_time(bot_modules, db, chicago_clock):
    chicago_clock(NOW)
    row = db.table("metiche_wakeups").insert({
        "channel_id": "910000000000000016",
        "person": "Daniel",
        "wake_time": "2031-01-15T20:25:00",
        "status": "scheduled",
    }).execute().data[0]

    bot_modules["metichebot"].mark_wakeup_sent(row["id"])

    stored = db.table("metiche_wakeups").select("status,sent_at").eq("id", row["id"]).execute().data[0]
    assert stored["status"] == "sent"
    assert stored["sent_at"] == CHICAGO_WALL_TIME
