# ABOUTME: Regression tests for bug #18: !mbraindump keeps its W and H buckets, skips duplicate T items
# ABOUTME: and ends without the dead "launch session" prompt, against the local Supabase stack.
import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

TODAY = "2031-01-15"  # a Wednesday (tests/integration/conftest.py DEFAULT_NOW)
WEEK_OF = "2031-01-13"
WEEK_END = "2031-01-19"
HEAVEN_ID = 823352347715174421
CHANNEL_ID = 910000000000000018

DUMP = "fix the gate, buy screws, call the inspector, repaint the shed"
SORT = "T: 1\nW: 2, 3\nH: 4"


async def _braindump(metiche_bot, make_ctx, script_replies, replies):
    ctx = make_ctx(author_id=HEAVEN_ID, channel_id=CHANNEL_ID)
    queue = script_replies(metiche_bot, ctx, replies)
    await metiche_bot.get_command("mbraindump").callback(ctx)
    return ctx, queue


def _latest_heaven_week(db):
    rows = (
        db.table("metiche_weekly")
        .select("calendar_json")
        .eq("week_of", WEEK_OF)
        .order("id", desc=True)
        .limit(1)
        .execute()
        .data
    )
    return rows[0]["calendar_json"].get("Heaven", {}) if rows else {}


async def test_week_items_are_saved_to_the_weekly_calendar(metiche_bot, make_ctx, script_replies, db):
    await _braindump(metiche_bot, make_ctx, script_replies, [DUMP, SORT])

    week_tasks = [task["text"] for task in _latest_heaven_week(db).get(WEEK_END, [])]
    assert week_tasks == ["buy screws", "call the inspector"]


async def test_hold_items_are_saved_as_held_important_items(metiche_bot, make_ctx, script_replies, db):
    await _braindump(metiche_bot, make_ctx, script_replies, [DUMP, SORT])

    rows = (
        db.table("metiche_important_items")
        .select("item,status")
        .eq("channel_id", str(CHANNEL_ID))
        .execute()
        .data
    )
    assert [(r["item"], r["status"]) for r in rows] == [("repaint the shed", "held")]


async def test_today_items_already_listed_are_not_duplicated(
    metiche_bot, make_ctx, script_replies, factories, db
):
    factories.daily_tasks("heaven", TODAY, ["Fix the gate"])

    await _braindump(metiche_bot, make_ctx, script_replies, [DUMP, "T: 1, 2"])

    rows = db.table("daily_tasks").select("task").eq("calendar_key", "heaven").eq("date", TODAY).execute().data
    assert sorted(r["task"] for r in rows) == ["Fix the gate", "buy screws"]


async def test_braindump_ends_without_a_launch_prompt(metiche_bot, make_ctx, script_replies):
    ctx, unused = await _braindump(metiche_bot, make_ctx, script_replies, [DUMP, SORT])

    assert unused == []
    assert "Next step is wiring" not in ctx.sent_text
    assert "!mtoday" in str(ctx.sent[-1])
