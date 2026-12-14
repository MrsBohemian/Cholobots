# ABOUTME: Regression tests for bug #413: `add <step>` in a Metichebot day linked to a Crudo job adds a punch-list step.
# ABOUTME: Builds a TimeSession directly and drives the time listener against the local Supabase stack.
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from .fakes import FakeChannel, FakeContext, FakeGuild, FakeMessage, FakeUser, get_listener

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("metiche_sqlite")]

CHICAGO = ZoneInfo("America/Chicago")
START = datetime(2031, 1, 15, 10, 0, tzinfo=CHICAGO)
NOW = datetime(2031, 1, 15, 10, 20, tzinfo=CHICAGO)
CHANNEL_ID = 910000000000000005
AUTHOR_ID = 823352347715174421
TODAY = [{"text": "call inspector", "done": False}]


def _task_rows(db, project):
    return (
        db.table("crudo_project_tasks").select("*").eq("project_id", project["id"])
        .order("task_order").execute().data
    )


def _labor_entries(db, project):
    return db.table("crudo_labor_entries").select("*").eq("project_id", project["id"]).execute().data


def _linked_session(bot_modules, project, task):
    session = bot_modules["metichebot"].TimeSession(
        channel_id=CHANNEL_ID,
        person="Heaven",
        date_iso="2031-01-15",
        date_label="Jan 15",
        last_timestamp=START.isoformat(),
        setup_complete=True,
    )
    session.daily_tasks = [dict(item) for item in TODAY]
    session.crudo_project_id = project["id"]
    session.crudo_project_name = project["project_name"]
    session.crudo_task_id = task["id"]
    session.crudo_task_name = task["task_name"]
    session.active_task = task["task_name"]
    session.focus_started_at = START.isoformat()
    bot_modules["metichebot"].active_time_sessions[CHANNEL_ID] = session
    return session


def _plain_session(bot_modules, items):
    session = bot_modules["metichebot"].TimeSession(
        channel_id=CHANNEL_ID,
        person="Heaven",
        date_iso="2031-01-15",
        date_label="Jan 15",
        last_timestamp=START.isoformat(),
        setup_complete=True,
    )
    session.daily_tasks = [{"text": item, "done": False} for item in items]
    session.active_task = items[0]
    session.focus_started_at = START.isoformat()
    bot_modules["metichebot"].active_time_sessions[CHANNEL_ID] = session
    return session


async def _say(metiche_bot, monkeypatch, text):
    """Send a non-command message through Metichebot's time listener in the session channel."""
    channel = FakeChannel(CHANNEL_ID)
    message = FakeMessage(text, FakeUser(AUTHOR_ID), channel, FakeGuild())

    async def get_context(msg):
        return FakeContext(msg.author, msg.channel, msg.guild, msg, metiche_bot)

    monkeypatch.setattr(metiche_bot, "get_context", get_context)
    await get_listener(metiche_bot, "metiche_time_listener")(message)
    return "\n".join(str(item) for item in channel.sent)


def _new_step(db, project, name="Level pad"):
    return [row for row in _task_rows(db, project) if row["task_name"] == name]


async def test_add_between_job_steps_adds_punch_step(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    rows = _task_rows(db, project)
    session = _linked_session(bot_modules, project, rows[0])
    session.active_task = None
    session.crudo_task_id = None
    session.crudo_task_name = None
    session.current_state = "active"
    chicago_clock(NOW)

    reply = await _say(metiche_bot, monkeypatch, "add Level pad")

    added = _new_step(db, project)
    assert len(added) == 1
    assert added[0]["status"] == "pending"
    assert added[0]["task_order"] == max(row["task_order"] for row in rows) + 1
    assert session.daily_tasks == TODAY
    assert "➕ Added to Test Faucet 51: **Level pad** (step 3)" in reply
    assert "What's next?" in reply
    assert "3. Level pad" in reply

    await _say(metiche_bot, monkeypatch, "3")

    assert session.crudo_task_id == added[0]["id"]


async def test_add_while_job_step_runs_keeps_step_and_timer(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    step = _task_rows(db, project)[0]
    session = _linked_session(bot_modules, project, step)
    chicago_clock(NOW)

    reply = await _say(metiche_bot, monkeypatch, "add Level pad")

    assert len(_new_step(db, project)) == 1
    assert session.active_task == step["task_name"]
    assert session.crudo_task_id == step["id"]
    assert session.focus_started_at == START.isoformat()
    assert session.last_timestamp == START.isoformat()
    assert session.blocks == []
    assert session.daily_tasks == TODAY
    assert _labor_entries(db, project) == []
    assert f"🟢 Still on: {step['task_name']}" in reply


async def test_add_while_paused_in_job_stays_paused(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    step = _task_rows(db, project)[0]
    session = _linked_session(bot_modules, project, step)
    session.current_state = "paused"
    session.active_task = None
    session.paused_task = step["task_name"]
    chicago_clock(NOW)

    reply = await _say(metiche_bot, monkeypatch, "add Level pad")

    assert len(_new_step(db, project)) == 1
    assert session.current_state == "paused"
    assert session.paused_task == step["task_name"]
    assert session.daily_tasks == TODAY
    assert "⏸️ Still paused" in reply


async def test_add_without_job_adds_to_today(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    session = _plain_session(bot_modules, ["clean kitchen"])
    chicago_clock(NOW)

    reply = await _say(metiche_bot, monkeypatch, "add Level pad")

    assert [item["text"] for item in session.daily_tasks] == ["clean kitchen", "Level pad"]
    assert _new_step(db, project) == []
    assert "➕ Added to today: Level pad" in reply
