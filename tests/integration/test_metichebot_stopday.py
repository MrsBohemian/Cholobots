# ABOUTME: Regression tests for Metichebot's time-ending paths (!mstopday, a new plan, drift, !mdone) against the local Supabase stack.
# ABOUTME: Builds a TimeSession directly, then drives the command callbacks or the time listener.
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from .fakes import TIMEOUT, FakeChannel, FakeContext, FakeGuild, FakeMessage, FakeUser, get_listener

pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("metiche_sqlite")]

CHICAGO = ZoneInfo("America/Chicago")
START = datetime(2031, 1, 15, 10, 0, tzinfo=CHICAGO)
STOP = datetime(2031, 1, 15, 10, 20, tzinfo=CHICAGO)
CHANNEL_ID = 910000000000000005
AUTHOR_ID = 823352347715174421


def _linked_session(bot_modules, project, task):
    session = bot_modules["metichebot"].TimeSession(
        channel_id=CHANNEL_ID,
        person="Heaven",
        date_iso="2031-01-15",
        date_label="Jan 15",
        last_timestamp=START.isoformat(),
        setup_complete=True,
    )
    session.crudo_project_id = project["id"]
    session.crudo_project_name = project["project_name"]
    session.crudo_task_id = task["id"]
    session.crudo_task_name = task["task_name"]
    session.active_task = task["task_name"]
    bot_modules["metichebot"].active_time_sessions[CHANNEL_ID] = session
    return session


def _first_task(db, project):
    return db.table("crudo_project_tasks").select("*").eq("project_id", project["id"]).order("task_order").execute().data[0]


async def test_mstopday_logs_final_block_as_labor_entry(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    _linked_session(bot_modules, project, task)
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mstopday").callback(ctx)

    entries = db.table("crudo_labor_entries").select("*").eq("project_id", project["id"]).execute().data
    assert len(entries) == 1
    assert entries[0]["task_id"] == task["id"]
    assert entries[0]["actual_minutes"] == 20


async def test_mstopday_reports_totals_and_ends_session(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.blocks.append({
        "date": "2031-01-15",
        "start": START.isoformat(),
        "end": START.isoformat(),
        "duration_minutes": 15,
        "duration_label": "15m",
        "activity": "earlier work",
        "source": "test",
    })
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mstopday").callback(ctx)

    assert CHANNEL_ID not in bot_modules["metichebot"].active_time_sessions
    assert "Blocks logged:" in ctx.sent_text
    assert "Total accounted: 35m" in ctx.sent_text


def _labor_entries(db, project):
    return db.table("crudo_labor_entries").select("*").eq("project_id", project["id"]).execute().data


async def _say(metiche_bot, monkeypatch, text):
    """Send a non-command message through Metichebot's time listener in the session channel."""
    channel = FakeChannel(CHANNEL_ID)
    message = FakeMessage(text, FakeUser(AUTHOR_ID), channel, FakeGuild())

    async def get_context(msg):
        return FakeContext(msg.author, msg.channel, msg.guild, msg, metiche_bot)

    monkeypatch.setattr(metiche_bot, "get_context", get_context)
    await get_listener(metiche_bot, "metiche_time_listener")(message)
    return channel


async def test_mstopday_without_setup_logs_nothing(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.setup_complete = False
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mstopday").callback(ctx)

    assert _labor_entries(db, project) == []
    assert CHANNEL_ID not in bot_modules["metichebot"].active_time_sessions


async def test_drift_verb_writes_project_labor_without_task(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.active_task = task["task_name"]
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, "drift youtube rabbit hole")

    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] is None
    assert entries[0]["actual_minutes"] == 20
    assert entries[0]["source"] == "metiche:drift"
    assert entries[0]["notes"] == "youtube rabbit hole"
    assert session.active_task == "youtube rabbit hole"
    assert session.blocks[-1]["planned_focus"] == task["task_name"]


async def test_queonda_drift_writes_project_labor_without_task(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.active_task = task["task_name"]
    session.awaiting_checkin_response = True
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, "doing estimates instead")

    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] is None
    assert entries[0]["actual_minutes"] == 20
    assert entries[0]["source"] == "metiche:que_onda_drift"
    assert session.awaiting_checkin_response is False


async def test_mdone_completes_crudo_task(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.active_task = task["task_name"]
    session.focus_started_at = START.isoformat()
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mdone").callback(ctx)

    stored = db.table("crudo_project_tasks").select("status").eq("id", task["id"]).execute().data[0]
    assert stored["status"] == "completed"
    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] == task["id"]
    assert entries[0]["actual_minutes"] == 20


async def test_mstopday_after_drift_logs_final_block_without_task(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.current_state = "drift"
    session.active_task = "youtube rabbit hole"
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mstopday").callback(ctx)

    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] is None
    assert entries[0]["actual_minutes"] == 20


async def test_mstopday_while_paused_logs_no_work(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.current_state = "paused"
    session.active_task = None
    session.paused_task = task["task_name"]
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mstopday").callback(ctx)

    assert _labor_entries(db, project) == []
    assert session.blocks == []
    assert CHANNEL_ID not in bot_modules["metichebot"].active_time_sessions


def _paused_session(bot_modules, project, task):
    session = _linked_session(bot_modules, project, task)
    session.current_state = "paused"
    session.active_task = None
    session.paused_task = task["task_name"]
    return session


async def test_resume_after_pause_writes_no_labor_for_the_break(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)

    chicago_clock(datetime(2031, 1, 15, 10, 20, tzinfo=CHICAGO))
    await _say(metiche_bot, monkeypatch, "pause lunch")
    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] == task["id"]
    assert entries[0]["actual_minutes"] == 20

    resumed_at = datetime(2031, 1, 15, 11, 20, tzinfo=CHICAGO)
    chicago_clock(resumed_at)
    channel = await _say(metiche_bot, monkeypatch, "resume")
    assert len(_labor_entries(db, project)) == 1
    assert session.current_state == "active"
    assert session.active_task == task["task_name"]
    assert session.last_timestamp == resumed_at.isoformat()
    assert session.blocks[-1]["paused"] is True
    replies = "\n".join(str(item) for item in channel.sent)
    assert "Break: 1h" in replies
    assert "Total accounted today: 20m" in replies

    chicago_clock(datetime(2031, 1, 15, 11, 30, tzinfo=CHICAGO))
    await _say(metiche_bot, monkeypatch, "set the first panel")
    minutes = sorted(entry["actual_minutes"] for entry in _labor_entries(db, project))
    assert minutes == [10, 20]
    assert all(entry["task_id"] == task["id"] for entry in _labor_entries(db, project))


async def test_message_while_paused_writes_no_labor(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    _paused_session(bot_modules, project, task)
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, "back from lunch")

    assert _labor_entries(db, project) == []


async def test_switch_while_paused_writes_no_labor_for_the_break(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    tasks = db.table("crudo_project_tasks").select("*").eq("project_id", project["id"]).order("task_order").execute().data
    session = _paused_session(bot_modules, project, tasks[0])
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, "switch 2")

    assert _labor_entries(db, project) == []
    assert session.crudo_task_id == tasks[1]["id"]


async def test_pause_twice_keeps_paused_task(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    session = _paused_session(bot_modules, project, task)
    chicago_clock(STOP)

    paused = await _say(metiche_bot, monkeypatch, "pause still lunch")

    assert _labor_entries(db, project) == []
    assert session.paused_task == task["task_name"]
    assert f"⏸️ Paused: {task['task_name']}" in "\n".join(str(item) for item in paused.sent)

    resumed = await _say(metiche_bot, monkeypatch, "resume")

    assert f"▶️ Resumed: {task['task_name']}" in "\n".join(str(item) for item in resumed.sent)


async def test_mstopday_while_waiting_for_next_task_logs_no_work(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db
):
    # `done` clears active_task but leaves current_state "active"; the wait is not work.
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.current_state = "active"
    session.active_task = None
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mstopday").callback(ctx)

    assert _labor_entries(db, project) == []
    assert session.blocks == []
    assert CHANNEL_ID not in bot_modules["metichebot"].active_time_sessions


async def test_listener_message_while_drifting_writes_project_labor_without_task(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.current_state = "drift"
    session.active_task = "youtube rabbit hole"
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, "still watching videos")

    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] is None
    assert entries[0]["actual_minutes"] == 20


async def test_mdone_other_item_keeps_active_crudo_focus(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.active_task = task["task_name"]
    session.focus_started_at = START.isoformat()
    session.daily_tasks = [
        {"text": task["task_name"], "done": False},
        {"text": "call the supplier", "done": False},
    ]
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mdone").callback(ctx, target="2")

    stored = db.table("crudo_project_tasks").select("status").eq("id", task["id"]).execute().data[0]
    assert stored["status"] != "completed"
    assert session.active_task == task["task_name"]
    assert session.crudo_task_id == task["id"]
    assert [item["done"] for item in session.daily_tasks] == [False, True]


# Bug #372: starting a new plan replaces the channel's session; the open stretch must be logged first.
@pytest.mark.parametrize(
    ("command", "replies"),
    [("mengine", [TIMEOUT]), ("mschedule", ["cancel"]), ("mtoday", ["cancel"])],
)
async def test_new_plan_logs_outgoing_sessions_final_block(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db, script_replies, command, replies
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    _linked_session(bot_modules, project, task)
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)
    script_replies(metiche_bot, ctx, replies)

    await metiche_bot.get_command(command).callback(ctx)

    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] == task["id"]
    assert entries[0]["actual_minutes"] == 20
    assert CHANNEL_ID not in bot_modules["metichebot"].active_time_sessions
