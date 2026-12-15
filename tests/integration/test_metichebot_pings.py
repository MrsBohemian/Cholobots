# ABOUTME: Regression tests for bugs #1 and #384: Que Onda ping schedules that outlive their session, stale fetched rows, per-person quiet, owner-only activity.
# ABOUTME: Inserts metiche_ping_schedules rows directly and drives one scheduler tick or the command callbacks.
from datetime import datetime, timedelta

import pytest

from .conftest import DEFAULT_NOW
from .fakes import TIMEOUT, FakeChannel, FakeContext, FakeGuild, FakeMessage, FakeUser, get_listener

# metiche_sqlite: a new plan over a live session logs its final block, which writes a SQLite check-in (bug #372).
pytestmark = [pytest.mark.integration, pytest.mark.asyncio, pytest.mark.usefixtures("metiche_sqlite")]

CHANNEL_ID = 910000000000000011
HEAVEN_ID = 823352347715174421
DANIEL_ID = 532299697843601419
DUE = (DEFAULT_NOW - timedelta(minutes=1)).isoformat()


def _schedule(db, person, user_id, status="active", is_on=True, next_ping_at=DUE):
    return db.table("metiche_ping_schedules").insert({
        "channel_id": str(CHANNEL_ID),
        "user_id": str(user_id),
        "person": person,
        "interval_minutes": 15,
        "next_ping_at": next_ping_at,
        "prompt": "¿Qué onda? Still on tile, or did something change?",
        "source": "mtoday",
        "status": status,
        "is_on": is_on,
    }).execute().data[0]


def _row(db, row_id):
    return db.table("metiche_ping_schedules").select("*").eq("id", row_id).execute().data[0]


def _session(bot_modules, person, last_activity=None):
    session = bot_modules["metichebot"].TimeSession(
        channel_id=CHANNEL_ID,
        person=person,
        date_iso="2031-01-15",
        date_label="Jan 15",
        last_timestamp=DEFAULT_NOW.isoformat(),
        last_activity_timestamp=last_activity,
        setup_complete=True,
        active_task="tile",
    )
    bot_modules["metichebot"].active_time_sessions[CHANNEL_ID] = session
    return session


def _channel(metiche_bot, monkeypatch):
    channel = FakeChannel(CHANNEL_ID)
    monkeypatch.setattr(metiche_bot, "get_channel", lambda cid: channel if cid == CHANNEL_ID else None)
    return channel


async def _tick(metiche_bot, bot_modules):
    await bot_modules["metichebot"].MeticheManager(metiche_bot).process_due_pings(DEFAULT_NOW)


async def test_due_ping_without_session_is_stopped_with_notice(metiche_bot, bot_modules, db, monkeypatch):
    row = _schedule(db, "Heaven", HEAVEN_ID)
    channel = _channel(metiche_bot, monkeypatch)

    await _tick(metiche_bot, bot_modules)

    stopped = _row(db, row["id"])
    assert stopped["status"] == "stopped"
    assert stopped["is_on"] is False
    assert len(channel.sent) == 1
    assert f"<@{HEAVEN_ID}>" in channel.sent[0]
    assert "!mtoday" in channel.sent[0]

    await _tick(metiche_bot, bot_modules)

    assert len(channel.sent) == 1


async def test_due_ping_for_displaced_person_is_stopped(metiche_bot, bot_modules, db, monkeypatch):
    _session(bot_modules, "Daniel", last_activity=(DEFAULT_NOW - timedelta(minutes=5)).isoformat())
    heaven = _schedule(db, "Heaven", HEAVEN_ID)
    daniel = _schedule(db, "Daniel", DANIEL_ID, next_ping_at=(DEFAULT_NOW + timedelta(minutes=10)).isoformat())
    channel = _channel(metiche_bot, monkeypatch)

    await _tick(metiche_bot, bot_modules)

    assert _row(db, heaven["id"])["status"] == "stopped"
    assert _row(db, daniel["id"])["status"] == "active"
    assert _row(db, daniel["id"])["is_on"] is True
    assert len(channel.sent) == 1
    assert channel.sent[0].startswith(f"<@{HEAVEN_ID}> ")


async def test_due_ping_with_owner_session_mentions_user_and_advances(metiche_bot, bot_modules, db, monkeypatch):
    session = _session(bot_modules, "Heaven", last_activity=(DEFAULT_NOW - timedelta(minutes=30)).isoformat())
    row = _schedule(db, "Heaven", HEAVEN_ID)
    channel = _channel(metiche_bot, monkeypatch)

    await _tick(metiche_bot, bot_modules)

    after = _row(db, row["id"])
    assert after["status"] == "active"
    assert after["is_on"] is True
    assert datetime.fromisoformat(after["next_ping_at"]) > datetime.fromisoformat(row["next_ping_at"])
    assert channel.sent == [f"<@{HEAVEN_ID}> ¿Qué onda? Still on tile, or did something change?"]
    assert session.awaiting_checkin_response is True


async def test_mquiet_stops_only_callers_schedule(metiche_bot, db, make_ctx):
    heaven = _schedule(db, "Heaven", HEAVEN_ID)
    daniel = _schedule(db, "Daniel", DANIEL_ID)
    ctx = make_ctx(author_id=HEAVEN_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mquiet").callback(ctx)

    assert _row(db, heaven["id"])["status"] == "stopped"
    assert _row(db, daniel["id"])["status"] == "active"
    assert "tus Que Onda pings" in ctx.sent_text


async def test_mquiet_all_stops_every_schedule_in_channel(metiche_bot, db, make_ctx):
    heaven = _schedule(db, "Heaven", HEAVEN_ID)
    daniel = _schedule(db, "Daniel", DANIEL_ID)
    ctx = make_ctx(author_id=HEAVEN_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mquiet").callback(ctx, "all")

    assert _row(db, heaven["id"])["status"] == "stopped"
    assert _row(db, daniel["id"])["status"] == "stopped"
    assert "todo el canal" in ctx.sent_text


async def test_mquiet_stops_paused_row(metiche_bot, db, make_ctx):
    heaven = _schedule(db, "Heaven", HEAVEN_ID, status="paused", is_on=False)
    ctx = make_ctx(author_id=HEAVEN_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mquiet").callback(ctx)

    assert _row(db, heaven["id"])["status"] == "stopped"


async def test_mengine_stops_callers_schedule(metiche_bot, bot_modules, db, make_ctx, script_replies):
    _session(bot_modules, "Heaven")
    heaven = _schedule(db, "Heaven", HEAVEN_ID)
    ctx = make_ctx(author_id=HEAVEN_ID, channel_id=CHANNEL_ID)
    script_replies(metiche_bot, ctx, [TIMEOUT])

    await metiche_bot.get_command("mengine").callback(ctx)

    assert _row(db, heaven["id"])["status"] == "stopped"


async def test_other_person_discarding_session_leaves_displaced_schedule_for_notice(
    metiche_bot, bot_modules, db, make_ctx, script_replies, monkeypatch
):
    _session(bot_modules, "Heaven")
    heaven = _schedule(db, "Heaven", HEAVEN_ID)
    daniel = _schedule(db, "Daniel", DANIEL_ID)
    ctx = make_ctx(author_id=DANIEL_ID, channel_id=CHANNEL_ID)
    script_replies(metiche_bot, ctx, [TIMEOUT])

    await metiche_bot.get_command("mengine").callback(ctx)

    assert _row(db, daniel["id"])["status"] == "stopped"
    assert _row(db, heaven["id"])["status"] == "active"

    channel = _channel(metiche_bot, monkeypatch)
    await _tick(metiche_bot, bot_modules)

    assert _row(db, heaven["id"])["status"] == "stopped"
    assert len(channel.sent) == 1
    assert channel.sent[0].startswith(f"<@{HEAVEN_ID}> ")


async def _say(metiche_bot, monkeypatch, author_id, text):
    message = FakeMessage(text, FakeUser(author_id), FakeChannel(CHANNEL_ID), FakeGuild())

    async def get_context(msg):
        return FakeContext(msg.author, msg.channel, msg.guild, msg, metiche_bot)

    monkeypatch.setattr(metiche_bot, "get_context", get_context)
    await get_listener(metiche_bot, "metiche_time_listener")(message)


async def test_other_users_message_does_not_postpone_owner_ping(metiche_bot, bot_modules, monkeypatch):
    old = (DEFAULT_NOW - timedelta(minutes=30)).isoformat()
    session = _session(bot_modules, "Heaven", last_activity=old)
    session.setup_complete = False

    await _say(metiche_bot, monkeypatch, DANIEL_ID, "anyone seen the drill?")

    assert session.last_activity_timestamp == old

    await _say(metiche_bot, monkeypatch, HEAVEN_ID, "still on it")

    assert session.last_activity_timestamp == DEFAULT_NOW.isoformat()


async def test_orphaned_ping_in_unknown_channel_is_stopped(metiche_bot, bot_modules, db, monkeypatch):
    row = _schedule(db, "Heaven", HEAVEN_ID)
    monkeypatch.setattr(metiche_bot, "get_channel", lambda cid: None)

    await _tick(metiche_bot, bot_modules)

    assert _row(db, row["id"])["status"] == "stopped"


async def test_orphaned_ping_in_waiting_channel_is_stopped_without_notice(metiche_bot, bot_modules, db, monkeypatch):
    row = _schedule(db, "Heaven", HEAVEN_ID)
    channel = _channel(metiche_bot, monkeypatch)
    metichebot = bot_modules["metichebot"]
    monkeypatch.setattr(metichebot, "channels_waiting_for_command", {CHANNEL_ID})

    await _tick(metiche_bot, bot_modules)

    assert _row(db, row["id"])["status"] == "stopped"
    assert channel.sent == []


async def test_scheduler_skips_channel_while_ping_stop_is_in_flight(metiche_bot, bot_modules, db, monkeypatch):
    _session(bot_modules, "Heaven", last_activity=(DEFAULT_NOW - timedelta(minutes=30)).isoformat())
    row = _schedule(db, "Heaven", HEAVEN_ID)
    channel = _channel(metiche_bot, monkeypatch)
    metichebot = bot_modules["metichebot"]
    monkeypatch.setitem(metichebot.channels_stopping_pings, CHANNEL_ID, 1)

    await _tick(metiche_bot, bot_modules)

    assert channel.sent == []
    assert _row(db, row["id"])["next_ping_at"] == row["next_ping_at"]


async def test_stop_marks_channel_in_flight_until_it_finishes(bot_modules, monkeypatch):
    metichebot = bot_modules["metichebot"]
    seen = []
    monkeypatch.setattr(
        metichebot, "stop_ping_schedules", lambda channel_id, person=None: seen.append(dict(metichebot.channels_stopping_pings))
    )

    assert await metichebot.stop_ping_schedules_off_loop(CHANNEL_ID, "Heaven") is True

    assert seen == [{CHANNEL_ID: 1}]
    assert metichebot.channels_stopping_pings == {}

    def boom(channel_id, person=None):
        raise RuntimeError("db down")

    monkeypatch.setattr(metichebot, "stop_ping_schedules", boom)

    assert await metichebot.stop_ping_schedules_off_loop(CHANNEL_ID, "Heaven") is False
    assert metichebot.channels_stopping_pings == {}


async def test_stop_does_not_disable_schedule_rearmed_while_in_flight(metiche_bot, bot_modules, db, monkeypatch):
    row = _schedule(db, "Heaven", HEAVEN_ID)
    channel = _channel(metiche_bot, monkeypatch)
    metichebot = bot_modules["metichebot"]
    # The tick fetched the row, then a new !mtoday re-armed it (upsert resets next_ping_at).
    rearmed = db.table("metiche_ping_schedules").update(
        {"next_ping_at": (DEFAULT_NOW + timedelta(minutes=15)).isoformat()}
    ).eq("id", row["id"]).execute().data[0]
    monkeypatch.setattr(metichebot, "fetch_due_pings", lambda now: [row])

    await _tick(metiche_bot, bot_modules)

    after = _row(db, row["id"])
    assert after["status"] == "active"
    assert after["is_on"] is True
    assert after["next_ping_at"] == rearmed["next_ping_at"]
    assert channel.sent == []


async def test_stop_sends_no_notice_for_row_stopped_while_in_flight(metiche_bot, bot_modules, db, monkeypatch):
    row = _schedule(db, "Heaven", HEAVEN_ID)
    channel = _channel(metiche_bot, monkeypatch)
    metichebot = bot_modules["metichebot"]
    # The tick fetched the row, then !mquiet stopped it before the worker ran.
    db.table("metiche_ping_schedules").update(
        {"status": "stopped", "is_on": False}
    ).eq("id", row["id"]).execute()
    monkeypatch.setattr(metichebot, "fetch_due_pings", lambda now: [row])

    await _tick(metiche_bot, bot_modules)

    assert _row(db, row["id"])["status"] == "stopped"
    assert channel.sent == []


async def test_ping_stopped_after_fetch_is_not_sent(metiche_bot, bot_modules, db, monkeypatch):
    # Bug #384: !mquiet/!mstopday finished after the tick fetched the row but before it was sent.
    session = _session(bot_modules, "Heaven", last_activity=(DEFAULT_NOW - timedelta(minutes=30)).isoformat())
    row = _schedule(db, "Heaven", HEAVEN_ID)
    channel = _channel(metiche_bot, monkeypatch)
    metichebot = bot_modules["metichebot"]
    db.table("metiche_ping_schedules").update(
        {"status": "stopped", "is_on": False}
    ).eq("id", row["id"]).execute()
    monkeypatch.setattr(metichebot, "fetch_due_pings", lambda now: [row])

    await _tick(metiche_bot, bot_modules)

    after = _row(db, row["id"])
    assert after["status"] == "stopped"
    assert after["is_on"] is False
    assert channel.sent == []
    assert session.awaiting_checkin_response is False


async def test_ping_rearmed_after_fetch_is_not_sent_early(metiche_bot, bot_modules, db, monkeypatch):
    # Bug #384: a !mping re-armed the row after the fetch; the fresh schedule keeps its own next_ping_at.
    _session(bot_modules, "Heaven", last_activity=(DEFAULT_NOW - timedelta(minutes=30)).isoformat())
    row = _schedule(db, "Heaven", HEAVEN_ID)
    channel = _channel(metiche_bot, monkeypatch)
    metichebot = bot_modules["metichebot"]
    rearmed = db.table("metiche_ping_schedules").update(
        {"next_ping_at": (DEFAULT_NOW + timedelta(minutes=15)).isoformat()}
    ).eq("id", row["id"]).execute().data[0]
    monkeypatch.setattr(metichebot, "fetch_due_pings", lambda now: [row])

    await _tick(metiche_bot, bot_modules)

    assert _row(db, row["id"])["next_ping_at"] == rearmed["next_ping_at"]
    assert channel.sent == []


async def test_mengine_still_prompts_when_ping_stop_fails(
    metiche_bot, bot_modules, make_ctx, script_replies, monkeypatch
):
    def fail(*args, **kwargs):
        raise RuntimeError("supabase down")

    monkeypatch.setattr(bot_modules["metichebot"], "stop_ping_schedules", fail)
    ctx = make_ctx(author_id=HEAVEN_ID, channel_id=CHANNEL_ID)
    script_replies(metiche_bot, ctx, [TIMEOUT])

    await metiche_bot.get_command("mengine").callback(ctx)

    assert "How much additional money" in ctx.sent_text
