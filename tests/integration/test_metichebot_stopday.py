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


# Bug #405: `resume <other step>` moves the labor to that step, as `switch` does.
async def test_resume_other_step_binds_labor_to_that_step(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    tasks = _task_rows(db, project)
    session = _paused_session(bot_modules, project, tasks[0])
    chicago_clock(STOP)

    resumed = await _say(metiche_bot, monkeypatch, "resume 2")

    assert _labor_entries(db, project) == []
    assert session.crudo_task_id == tasks[1]["id"]
    assert session.crudo_task_name == tasks[1]["task_name"]
    assert session.active_task == tasks[1]["task_name"]
    assert session.blocks[-1]["crudo_task_id"] == tasks[0]["id"]
    assert f"▶️ Resumed: {tasks[1]['task_name']}" in "\n".join(str(item) for item in resumed.sent)

    chicago_clock(datetime(2031, 1, 15, 10, 30, tzinfo=CHICAGO))
    await _say(metiche_bot, monkeypatch, "set the first panel")

    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] == tasks[1]["id"]
    assert entries[0]["actual_minutes"] == 10


async def test_resume_other_step_by_name_binds_that_step(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    tasks = _task_rows(db, project)
    session = _paused_session(bot_modules, project, tasks[0])
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, f"resume {tasks[1]['task_name'].lower()}")

    assert _labor_entries(db, project) == []
    assert session.crudo_task_id == tasks[1]["id"]
    assert session.active_task == tasks[1]["task_name"]


async def test_resume_non_step_leaves_job(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    tasks = _task_rows(db, project)
    session = _paused_session(bot_modules, project, tasks[0])
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, "resume call the supplier")

    assert session.crudo_project_id is None
    assert session.crudo_task_id is None
    assert session.active_task == "call the supplier"

    chicago_clock(datetime(2031, 1, 15, 10, 30, tzinfo=CHICAGO))
    await _say(metiche_bot, monkeypatch, "left a voicemail")

    assert _labor_entries(db, project) == []


async def test_resume_paused_step_by_name_keeps_binding(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    tasks = _task_rows(db, project)
    session = _paused_session(bot_modules, project, tasks[0])
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, f"resume {tasks[0]['task_name'].upper()}")

    assert session.crudo_project_id == project["id"]
    assert session.crudo_task_id == tasks[0]["id"]
    assert session.active_task == tasks[0]["task_name"]


def _between_steps_session(bot_modules, project, task):
    # The state `done` leaves on a job day: the project stays linked, no step is bound yet.
    session = _linked_session(bot_modules, project, task)
    session.current_state = "active"
    session.active_task = None
    session.crudo_task_id = None
    session.crudo_task_name = None
    return session


# Bug #406: the wait between `done` and the next step is job time with no step.
async def test_mstopday_between_steps_logs_wait_as_job_time(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    _between_steps_session(bot_modules, project, task)
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mstopday").callback(ctx)

    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] is None
    assert entries[0]["actual_minutes"] == 20
    assert entries[0]["source"] == "metiche:stopday"
    assert CHANNEL_ID not in bot_modules["metichebot"].active_time_sessions


async def test_mstopday_between_items_without_project_logs_nothing(
    metiche_bot, bot_modules, make_ctx, chicago_clock
):
    # `done` on a plain day clears active_task but leaves current_state "active"; the wait is not logged.
    session = _plain_session(bot_modules, ["a", "b"])
    session.active_task = None
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mstopday").callback(ctx)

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

    statuses = _task_statuses(db, project)
    assert statuses[0] != "completed"
    # Bug #377: in a job-linked session a number is a punch-list step, as in `switch 2`.
    assert statuses[1] == "completed"
    assert session.active_task == task["task_name"]
    assert session.crudo_task_id == task["id"]


async def test_mdone_other_item_without_project_checks_todays_list(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db
):
    session = _plain_session(bot_modules, ["a", "b"])
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mdone").callback(ctx, target="2")

    assert session.active_task == "a"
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


def _task_rows(db, project):
    return (
        db.table("crudo_project_tasks").select("*").eq("project_id", project["id"])
        .order("task_order").execute().data
    )


def _task_statuses(db, project):
    return [row["status"] for row in _task_rows(db, project)]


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


# Bug #377: `done <n>` for another step finishes that step and leaves the running one alone.
async def test_done_other_punch_step_keeps_active_crudo_focus(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.focus_started_at = START.isoformat()
    chicago_clock(STOP)

    channel = await _say(metiche_bot, monkeypatch, "done 2")

    assert _task_statuses(db, project) == ["pending", "completed"]
    assert session.active_task == task["task_name"]
    assert session.crudo_task_id == task["id"]
    assert session.focus_started_at == START.isoformat()
    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] == task["id"]
    assert entries[0]["actual_minutes"] == 20
    reply = "\n".join(str(item) for item in channel.sent)
    assert "step 2: Pending task 2" in reply
    assert f"Still on: {task['task_name']}" in reply


async def test_done_number_uses_punch_list_numbering_not_todays_list(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.focus_started_at = START.isoformat()
    session.daily_tasks = [
        {"text": "Test Faucet 51", "done": False},
        {"text": "call the supplier", "done": False},
    ]
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, "done 2")

    assert _task_statuses(db, project) == ["pending", "completed"]
    assert [item["done"] for item in session.daily_tasks] == [False, False]
    assert session.active_task == task["task_name"]


async def test_done_active_step_number_finishes_it(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.focus_started_at = START.isoformat()
    session.daily_tasks = [
        {"text": "Test Faucet 51", "done": False},
        {"text": "call the supplier", "done": False},
    ]
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, "done 1")

    assert _task_statuses(db, project) == ["completed", "pending"]
    assert session.active_task is None
    assert session.crudo_task_id is None
    assert session.crudo_project_id == project["id"]
    # Step 1 of the job is not item 1 of today's list.
    assert [item["done"] for item in session.daily_tasks] == [False, False]


@pytest.mark.parametrize("target", ["1", "9"])
async def test_done_unknown_or_completed_step_changes_nothing(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch, target
):
    project = factories.crudo_project(
        name="Test Faucet 51", status="active", tasks_completed=1, tasks_pending=1
    )
    task = _task_rows(db, project)[1]
    session = _linked_session(bot_modules, project, task)
    session.focus_started_at = START.isoformat()
    chicago_clock(STOP)

    channel = await _say(metiche_bot, monkeypatch, f"done {target}")

    assert _task_statuses(db, project) == ["completed", "pending"]
    assert session.active_task == task["task_name"]
    assert session.crudo_task_id == task["id"]
    assert _labor_entries(db, project) == []
    assert f"step {target}" in "\n".join(str(item) for item in channel.sent)


async def test_done_other_today_item_keeps_focus_without_project(
    metiche_bot, bot_modules, chicago_clock, monkeypatch
):
    session = _plain_session(bot_modules, ["a", "b"])
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, "done 2")

    assert [item["done"] for item in session.daily_tasks] == [False, True]
    assert session.active_task == "a"
    assert session.focus_started_at == START.isoformat()


async def test_pending_step_prompt_numbers_match_the_reply(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(
        name="Test Faucet 51", status="active", tasks_completed=1, tasks_pending=2
    )
    rows = _task_rows(db, project)
    session = _linked_session(bot_modules, project, rows[1])
    session.active_task = None
    session.crudo_task_id = None
    session.crudo_task_name = None
    session.current_state = "active"
    chicago_clock(STOP)

    # A reply that names no step re-prompts with the remaining steps.
    channel = await _say(metiche_bot, monkeypatch, "huh")

    reply = "\n".join(str(item) for item in channel.sent)
    assert "2. Pending task 2" in reply
    assert "3. Pending task 3" in reply
    assert "1. Pending task 2" not in reply

    await _say(metiche_bot, monkeypatch, "2")

    assert session.crudo_task_id == rows[1]["id"]


@pytest.mark.parametrize("name", ["Done task 1", "done task"])
async def test_done_completed_step_name_changes_nothing(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch, name
):
    project = factories.crudo_project(
        name="Test Faucet 51", status="active", tasks_completed=1, tasks_pending=1
    )
    task = _task_rows(db, project)[1]
    session = _linked_session(bot_modules, project, task)
    session.focus_started_at = START.isoformat()
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, f"done {name}")

    assert _task_statuses(db, project) == ["completed", "pending"]
    assert session.active_task == task["task_name"]
    assert session.crudo_task_id == task["id"]
    assert _labor_entries(db, project) == []


async def test_done_other_step_with_same_name_keeps_active_step(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    db.table("crudo_project_tasks").insert({
        "project_id": project["id"], "task_name": task["task_name"],
        "task_order": 2, "status": "pending",
    }).execute()
    session = _linked_session(bot_modules, project, task)
    session.focus_started_at = START.isoformat()
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, "done 2")

    assert _task_statuses(db, project) == ["pending", "completed"]
    assert session.active_task == task["task_name"]
    assert session.crudo_task_id == task["id"]


async def test_done_other_step_answers_a_pending_check_in(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=2)
    task = _first_task(db, project)
    session = _linked_session(bot_modules, project, task)
    session.focus_started_at = START.isoformat()
    session.awaiting_checkin_response = True
    chicago_clock(STOP)

    await _say(metiche_bot, monkeypatch, "done 2")

    assert session.awaiting_checkin_response is False
    assert _task_statuses(db, project) == ["pending", "completed"]


# Bug #406: picking the next step closes the wait as job time with no step, then times the step alone.
async def test_next_step_pick_logs_wait_as_job_time_without_step(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(
        name="Test Faucet 51", status="active", tasks_completed=1, tasks_pending=1
    )
    step = _task_rows(db, project)[1]
    session = _between_steps_session(bot_modules, project, step)

    chicago_clock(datetime(2031, 1, 15, 10, 15, tzinfo=CHICAGO))
    channel = await _say(metiche_bot, monkeypatch, "2")

    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] is None
    assert entries[0]["actual_minutes"] == 15
    assert entries[0]["source"] == "metiche:next_step"
    assert session.crudo_task_id == step["id"]
    assert session.active_task == step["task_name"]
    assert "(no step)" in "\n".join(str(item) for item in channel.sent)

    chicago_clock(STOP)
    await _say(metiche_bot, monkeypatch, "done")

    step_entries = [entry for entry in _labor_entries(db, project) if entry["task_id"] == step["id"]]
    assert len(step_entries) == 1
    assert step_entries[0]["actual_minutes"] == 5


async def test_immediate_next_step_pick_logs_nothing_extra(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(
        name="Test Faucet 51", status="active", tasks_completed=1, tasks_pending=1
    )
    step = _task_rows(db, project)[1]
    session = _between_steps_session(bot_modules, project, step)
    chicago_clock(START)

    channel = await _say(metiche_bot, monkeypatch, "2")

    assert _labor_entries(db, project) == []
    assert "Logged" not in "\n".join(str(item) for item in channel.sent)
    assert session.crudo_task_id == step["id"]


async def test_sub_minute_wait_is_not_charged_to_the_next_step(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(
        name="Test Faucet 51", status="active", tasks_completed=1, tasks_pending=1
    )
    step = _task_rows(db, project)[1]
    _between_steps_session(bot_modules, project, step)

    chicago_clock(datetime(2031, 1, 15, 10, 0, 30, tzinfo=CHICAGO))
    await _say(metiche_bot, monkeypatch, "2")
    chicago_clock(datetime(2031, 1, 15, 10, 5, 20, tzinfo=CHICAGO))
    await _say(metiche_bot, monkeypatch, "done")

    entries = _labor_entries(db, project)
    assert [(entry["task_id"], entry["actual_minutes"]) for entry in entries] == [(step["id"], 4)]


async def test_mstopday_right_after_done_logs_no_zero_minute_block(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    session = _between_steps_session(bot_modules, project, task)
    chicago_clock(datetime(2031, 1, 15, 10, 0, 30, tzinfo=CHICAGO))
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mstopday").callback(ctx)

    assert session.blocks == []
    assert "Logged 0m" not in ctx.sent_text
    assert CHANNEL_ID not in bot_modules["metichebot"].active_time_sessions


async def test_back_between_steps_logs_wait_as_job_time(
    metiche_bot, bot_modules, chicago_clock, factories, db, monkeypatch
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    session = _between_steps_session(bot_modules, project, task)
    chicago_clock(datetime(2031, 1, 15, 10, 10, tzinfo=CHICAGO))

    await _say(metiche_bot, monkeypatch, "back")

    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] is None
    assert entries[0]["actual_minutes"] == 10
    assert entries[0]["source"] == "metiche:leave_project"
    assert session.crudo_project_id is None


async def test_plain_next_item_pick_closes_wait_unassigned(
    metiche_bot, bot_modules, chicago_clock, monkeypatch
):
    session = _plain_session(bot_modules, ["a", "b", "c"])
    session.daily_tasks[0]["done"] = True
    session.active_task = None
    session.focus_started_at = None
    chicago_clock(datetime(2031, 1, 15, 10, 15, tzinfo=CHICAGO))

    await _say(metiche_bot, monkeypatch, "2")

    assert session.blocks[-1]["active_task"] is None
    assert session.blocks[-1]["duration_minutes"] == 15
    assert session.blocks[-1]["source"] == "next_item"
    assert session.active_task == "b"


@pytest.mark.parametrize(
    ("command", "replies"),
    [("mengine", [TIMEOUT]), ("mschedule", ["cancel"]), ("mtoday", ["cancel"])],
)
async def test_new_plan_between_steps_logs_wait_as_job_time(
    metiche_bot, bot_modules, make_ctx, chicago_clock, factories, db, script_replies, command, replies
):
    project = factories.crudo_project(name="Test Faucet 51", status="active", tasks_pending=1)
    task = _first_task(db, project)
    _between_steps_session(bot_modules, project, task)
    chicago_clock(STOP)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)
    script_replies(metiche_bot, ctx, replies)

    await metiche_bot.get_command(command).callback(ctx)

    entries = _labor_entries(db, project)
    assert len(entries) == 1
    assert entries[0]["task_id"] is None
    assert entries[0]["actual_minutes"] == 20
    assert CHANNEL_ID not in bot_modules["metichebot"].active_time_sessions
