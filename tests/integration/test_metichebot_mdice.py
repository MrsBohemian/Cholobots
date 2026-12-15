# ABOUTME: Regression tests for bug #55: !mdice's reason prompt, !mplan's schedule and the weekly body-double flag.
# ABOUTME: Drives the mdice/mplan callbacks and the Metichebot time listener against the local Supabase stack.
from datetime import timedelta

import pytest

from .fakes import FakeChannel, FakeContext, FakeGuild, FakeMessage, FakeUser, get_listener

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

AUTHOR_ID = 823352347715174421  # Heaven in DISCORD_USER_TO_PERSON
OTHER_ID = 900000000000000055
CHANNEL_ID = 910000000000000055
OTHER_CHANNEL_ID = 910000000000000056


def _message(content, author_id=AUTHOR_ID, channel_id=CHANNEL_ID):
    return FakeMessage(content, FakeUser(author_id), FakeChannel(channel_id), FakeGuild())


def _reasons(db):
    return [row["reason"] for row in db.table("metiche_reprogramming_logs").select("reason").execute().data]


async def _start_mdice(metiche_bot, make_ctx, monkeypatch):
    # A message the prompt does not take falls through to the time listener's own handling.
    async def get_context(msg):
        return FakeContext(msg.author, msg.channel, msg.guild, msg, metiche_bot)

    monkeypatch.setattr(metiche_bot, "get_context", get_context)
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)
    await metiche_bot.get_command("mdice").callback(ctx, "Daniel", statement="too tired")
    return ctx, get_listener(metiche_bot, "metiche_time_listener")


async def test_mdice_ignores_commands_and_other_channels_then_logs_reply(
    metiche_bot, make_ctx, chicago_clock, db, monkeypatch
):
    ctx, listener = await _start_mdice(metiche_bot, make_ctx, monkeypatch)
    assert "¿Por qué dice?" in ctx.channel.sent[0]

    await listener(_message("!mtoday"))
    await listener(_message("long week", channel_id=OTHER_CHANNEL_ID))
    await listener(_message("long week", author_id=OTHER_ID))
    assert _reasons(db) == []

    reply = _message("long week")
    await listener(reply)

    assert _reasons(db) == ["long week"]
    assert reply.channel.sent == ["📝 Logged reprogramming entry for Daniel."]


async def test_mdice_prompt_expires(metiche_bot, bot_modules, make_ctx, chicago_clock, db, monkeypatch):
    metiche = bot_modules["metichebot"]
    start = metiche.local_now()
    _, listener = await _start_mdice(metiche_bot, make_ctx, monkeypatch)

    chicago_clock(start + metiche.MDICE_REASON_TTL + timedelta(seconds=1))
    late = _message("long week")
    await listener(late)

    assert _reasons(db) == []
    assert late.channel.sent == []


async def test_mplan_shows_the_askers_schedule(metiche_bot, bot_modules, make_ctx, chicago_clock, db):
    metiche = bot_modules["metichebot"]
    week = metiche.week_of_monday(metiche.local_now())
    db.table("metiche_weekly").insert({
        "ts": metiche.local_now().isoformat(),
        "week_of": week,
        "calendar_json": {"Heaven": {week: [{"text": "Fake deck estimate", "done": False}]}},
    }).execute()
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    await metiche_bot.get_command("mplan").callback(ctx)

    assert "Heaven:" in ctx.channel.sent[0]
    assert "Fake deck estimate" in ctx.channel.sent[0]
    assert "Handley Man" not in ctx.channel.sent[0]


async def test_weekly_snapshot_keeps_body_double_answer(bot_modules, db):
    bot_modules["metichebot"].insert_metiche_weekly({
        "ts": "2031-01-15T10:00:00",
        "week_of": "2031-01-13",
        "wants_bodydouble": True,
    })

    rows = db.table("metiche_weekly").select("wants_accountant").eq("week_of", "2031-01-13").execute().data
    assert [row["wants_accountant"] for row in rows] == [True]
