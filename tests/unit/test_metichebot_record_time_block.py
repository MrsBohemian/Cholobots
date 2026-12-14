# ABOUTME: Pins record_time_block: marker handling for overlapping closes, and paused segments kept as breaks without labor.
# ABOUTME: Fakes the labor insert with a slow stand-in; no network, no Supabase.
import asyncio
import time
from datetime import datetime
from zoneinfo import ZoneInfo

CHICAGO = ZoneInfo("America/Chicago")
START = datetime(2031, 1, 15, 10, 0, tzinfo=CHICAGO)
NOW = datetime(2031, 1, 15, 10, 20, tzinfo=CHICAGO)


def test_overlapping_closes_insert_one_labor_entry(metichebot, monkeypatch):
    inserted = []

    def slow_insert(**kwargs):
        time.sleep(0.05)
        inserted.append(kwargs)

    monkeypatch.setattr(metichebot, "insert_crudo_labor_entry", slow_insert)
    session = metichebot.TimeSession(
        channel_id=1,
        person="Heaven",
        date_iso="2031-01-15",
        date_label="Jan 15",
        last_timestamp=START.isoformat(),
        setup_complete=True,
    )
    session.crudo_project_id = "project-1"

    async def two_messages():
        return await asyncio.gather(
            metichebot.record_time_block(session, NOW, "first", "message"),
            metichebot.record_time_block(session, NOW, "second", "message"),
        )

    blocks = asyncio.run(two_messages())

    assert [b["duration_minutes"] for b in blocks] == [20, 0]
    assert len(inserted) == 1
    assert session.last_timestamp == NOW.isoformat()


def test_paused_segment_writes_no_labor(metichebot, monkeypatch):
    inserted = []
    monkeypatch.setattr(metichebot, "insert_crudo_labor_entry", lambda **kwargs: inserted.append(kwargs))
    session = metichebot.TimeSession(
        channel_id=1,
        person="Heaven",
        date_iso="2031-01-15",
        date_label="Jan 15",
        last_timestamp=START.isoformat(),
        setup_complete=True,
    )
    session.crudo_project_id = "project-1"
    session.crudo_task_id = "task-1"
    session.current_state = "paused"

    block = asyncio.run(metichebot.record_time_block(session, NOW, "resume: kitchen", "resume"))

    assert inserted == []
    assert block["duration_minutes"] == 20
    assert block["paused"] is True
    assert session.labor_writes == 0
    assert session.last_timestamp == NOW.isoformat()


def test_total_minutes_leaves_out_paused_blocks(metichebot):
    blocks = [{"duration_minutes": 15}, {"duration_minutes": 60, "paused": True}]

    assert metichebot.total_minutes(blocks) == 15
