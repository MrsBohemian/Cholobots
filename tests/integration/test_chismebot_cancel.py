# ABOUTME: Regression tests for bug #9: Chismebot's session listener answers cancel words only for a user
# ABOUTME: with a Chismebot flow open, leaves `!cancel`/`!stop` to the command, and keeps "stop" as a lead note.
import pytest

from .fakes import FakeMessage, get_listener

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

AUTHOR_ID = 900000000000000009
CHANNEL_ID = 910000000000000009


@pytest.fixture
def ctx(make_ctx):
    return make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)


@pytest.fixture
def say(chisme_bot, ctx):
    listener = get_listener(chisme_bot, "handle_cremove_session")

    async def send(text):
        before = len(ctx.channel.sent)
        await listener(FakeMessage(text, ctx.author, ctx.channel, ctx.guild))
        return [str(m) for m in ctx.channel.sent[before:]]

    return send


def _rows(db, table, **eq):
    query = db.table(table).select("*")
    for column, value in eq.items():
        query = query.eq(column, value)
    return query.execute().data


@pytest.mark.parametrize("text", ["cancel", "stop", "nevermind", "never mind", "Cancel"])
async def test_bare_cancel_word_without_a_session_gets_no_reply(say, text):
    assert await say(text) == []


@pytest.mark.parametrize("text", ["!cancel", "!stop"])
async def test_listener_leaves_bang_cancel_to_the_command(chismebot_module, chisme_bot, ctx, say, text):
    await chisme_bot.get_command("lead").callback(ctx, raw="probe lead for bang cancel")

    assert await say(text) == []
    assert AUTHOR_ID in chismebot_module.lead_sessions


async def test_bang_stop_runs_the_cancel_command(chisme_bot, ctx, db):
    await chisme_bot.get_command("lead").callback(ctx, raw="probe lead for bang stop")
    before = len(ctx.channel.sent)

    await chisme_bot.get_command("stop").callback(ctx)

    assert [str(m) for m in ctx.channel.sent[before:]] == ["👍 Workflow cancelled.\n\n🗑️ Lead capture thrown away."]
    assert _rows(db, "chisme_leads", captured_by="tester") == []


@pytest.mark.parametrize("text", ["stop", "nevermind", "never mind"])
async def test_lead_capture_keeps_stop_words_as_notes(chismebot_module, chisme_bot, ctx, say, db, text):
    await chisme_bot.get_command("lead").callback(ctx, raw="met Jo Probe")

    replies = await say(text)

    assert len(replies) == 1 and "Added to lead capture (2 notes)" in replies[0]
    assert AUTHOR_ID in chismebot_module.lead_sessions
    assert _rows(db, "chisme_leads", captured_by="tester")[0]["raw_notes"] == f"met Jo Probe\n{text}"


async def test_bare_stop_still_cancels_an_open_chisme_flow(chismebot_module, chisme_bot, ctx, say, factories):
    factories.chisme_lead(raw_notes="probe lead in the inbox", status="unprocessed")
    await chisme_bot.get_command("leads").callback(ctx)
    assert AUTHOR_ID in chismebot_module.lead_processing_sessions

    assert await say("stop") == ["👍 Workflow cancelled.\n\nNothing was deleted. You can pick it back up later."]
    assert AUTHOR_ID not in chismebot_module.lead_processing_sessions


@pytest.fixture
def chismebot_module(bot_modules):
    return bot_modules["chismebot"]
