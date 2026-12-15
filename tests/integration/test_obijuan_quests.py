# ABOUTME: Regression tests for Obi Juan's quest commands against the local Supabase stack (bug #54).
# ABOUTME: Covers duplicate quest ids, exact-name payouts, closing a quest only after a payout, and status guards.
import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

OWNER_ID = 900000000000000021
CHANNEL_ID = 910000000000000021


def _quest(db, quest_id):
    return db.table("obijuan_quests").select("*").eq("quest_id", quest_id).execute().data[0]


def _assignments(db, quest_id):
    rows = db.table("obijuan_quest_assignments").select("*").eq("quest_id", quest_id).execute().data
    return {row["worker_name"]: row for row in rows}


async def _run(obijuan_bot, name, ctx, *args, **kwargs):
    bot, cog = obijuan_bot
    await bot.get_command(name).callback(cog, ctx, *args, **kwargs)


async def test_questcreate_refuses_an_existing_quest_id(obijuan_bot, factories, make_ctx, db):
    factories.obijuan_quest("test-deck", status="accepted", customer_name="Old Customer",
                            title="Old title", accepted_by_name="Test Sub")
    ctx = make_ctx(author_id=OWNER_ID, channel_id=CHANNEL_ID)

    await _run(obijuan_bot, "questcreate", ctx, "test-deck", "New Customer", title="New title")

    quest = _quest(db, "test-deck")
    assert (quest["status"], quest["customer_name"], quest["title"], quest["accepted_by_name"]) == (
        "accepted", "Old Customer", "Old title", "Test Sub",
    )
    assert "`test-deck`" in ctx.sent_text and "ya existe" in ctx.sent_text


async def test_questcreate_creates_a_new_quest(obijuan_bot, make_ctx, db):
    ctx = make_ctx(author_id=OWNER_ID, channel_id=CHANNEL_ID)

    await _run(obijuan_bot, "questcreate", ctx, "Test Fence", '"Fence Customer"', title="Fix fence")

    quest = _quest(db, "test-fence")
    assert (quest["status"], quest["customer_name"], quest["title"]) == ("open", "Fence Customer", "Fix fence")


async def test_payout_with_partial_name_lists_matches_and_pays_nobody(obijuan_bot, factories, make_ctx, db):
    factories.obijuan_quest("test-roof", status="accepted")
    factories.obijuan_assignment("test-roof", "1", "Juan Perez")
    factories.obijuan_assignment("test-roof", "2", "Juan Pablo")
    ctx = make_ctx(author_id=OWNER_ID, channel_id=CHANNEL_ID)

    await _run(obijuan_bot, "payout", ctx, "test-roof", "Juan", 300.0)

    rows = _assignments(db, "test-roof")
    assert [rows[name]["paid_amount"] for name in ("Juan Perez", "Juan Pablo")] == [None, None]
    assert "Juan Perez" in ctx.sent_text and "Juan Pablo" in ctx.sent_text


async def test_payout_with_single_partial_match_still_needs_exact_name(obijuan_bot, factories, make_ctx, db):
    factories.obijuan_quest("test-roof", status="accepted")
    factories.obijuan_assignment("test-roof", "1", "Juanito")
    ctx = make_ctx(author_id=OWNER_ID, channel_id=CHANNEL_ID)

    await _run(obijuan_bot, "payout", ctx, "test-roof", "Juan", 300.0)

    assert _assignments(db, "test-roof")["Juanito"]["paid_amount"] is None
    assert "Juanito" in ctx.sent_text


async def test_payout_pays_the_exact_name_match_only(obijuan_bot, factories, make_ctx, db):
    factories.obijuan_quest("test-roof", status="accepted")
    factories.obijuan_assignment("test-roof", "1", "Juan Perez")
    factories.obijuan_assignment("test-roof", "2", "Juan")
    ctx = make_ctx(author_id=OWNER_ID, channel_id=CHANNEL_ID)

    await _run(obijuan_bot, "payout", ctx, "test-roof", "juan", 300.0)

    rows = _assignments(db, "test-roof")
    assert (rows["Juan"]["paid_amount"], rows["Juan"]["status"]) == (300, "paid")
    assert rows["Juan Perez"]["paid_amount"] is None


async def test_payout_refuses_a_closed_quest(obijuan_bot, factories, make_ctx, db):
    factories.obijuan_quest("test-roof", status="paid_closed")
    factories.obijuan_assignment("test-roof", "1", "Juan")
    ctx = make_ctx(author_id=OWNER_ID, channel_id=CHANNEL_ID)

    await _run(obijuan_bot, "payout", ctx, "test-roof", "Juan", 300.0)

    assert _assignments(db, "test-roof")["Juan"]["paid_amount"] is None
    assert "paid_closed" in ctx.sent_text


async def test_paid_refuses_a_quest_with_no_payout(obijuan_bot, factories, make_ctx, db):
    factories.obijuan_quest("test-roof", status="work_complete_pending_invoice")
    factories.obijuan_assignment("test-roof", "1", "Juan")
    ctx = make_ctx(author_id=OWNER_ID, channel_id=CHANNEL_ID)

    await _run(obijuan_bot, "paid", ctx, "test-roof")

    assert _quest(db, "test-roof")["status"] == "work_complete_pending_invoice"
    assert "!opayout" in ctx.sent_text


async def test_paid_closes_a_quest_with_a_payout(obijuan_bot, factories, make_ctx, db):
    factories.obijuan_quest("test-roof", status="work_complete_pending_invoice")
    factories.obijuan_assignment("test-roof", "1", "Juan", status="paid", paid_amount=300)
    ctx = make_ctx(author_id=OWNER_ID, channel_id=CHANNEL_ID)

    await _run(obijuan_bot, "paid", ctx, "test-roof")

    assert _quest(db, "test-roof")["status"] == "paid_closed"


async def test_paid_reports_a_missing_quest(obijuan_bot, make_ctx):
    ctx = make_ctx(author_id=OWNER_ID, channel_id=CHANNEL_ID)

    await _run(obijuan_bot, "paid", ctx, "test-nope")

    assert "No quest found for `test-nope`" in ctx.sent_text


@pytest.mark.parametrize("status", ["paid_closed", "banana"])
async def test_setquest_refuses_status_outside_the_quest_flow(obijuan_bot, factories, make_ctx, db, status):
    factories.obijuan_quest("test-roof", status="accepted")
    ctx = make_ctx(author_id=OWNER_ID, channel_id=CHANNEL_ID)

    await _run(obijuan_bot, "setquest", ctx, "test-roof", "status", value=status)

    assert _quest(db, "test-roof")["status"] == "accepted"


async def test_setquest_sets_a_status_in_the_quest_flow(obijuan_bot, factories, make_ctx, db):
    factories.obijuan_quest("test-roof", status="accepted")
    ctx = make_ctx(author_id=OWNER_ID, channel_id=CHANNEL_ID)

    await _run(obijuan_bot, "setquest", ctx, "test-roof", "status", value="Work_Complete_Pending_Invoice")

    assert _quest(db, "test-roof")["status"] == "work_complete_pending_invoice"


async def test_accept_reports_a_quest_that_vanished_before_the_update(
    obijuan_bot, bot_modules, factories, make_ctx, monkeypatch
):
    factories.obijuan_quest("test-roof")
    ctx = make_ctx(author_id=OWNER_ID, channel_id=CHANNEL_ID)

    async def gone(*args, **kwargs):
        return None

    monkeypatch.setattr(bot_modules["obijuan"], "update_quest", gone)

    await _run(obijuan_bot, "accept", ctx, "test-roof", 150.0)

    assert "`test-roof`" in ctx.sent_text
