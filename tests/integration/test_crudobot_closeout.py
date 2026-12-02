# ABOUTME: Regression tests for Crudobot closeout against the local Supabase stack.
# ABOUTME: Drives !crudoclose through its callback with a fake context and scripted replies.
import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

AUTHOR_ID = 900000000000000001
CHANNEL_ID = 910000000000000001


def _project_row(db, project):
    return db.table("crudo_projects").select("*").eq("id", project["id"]).execute().data[0]


async def _run_crudoclose(crudo_bot, make_ctx, script_replies, name, replies=("done", "7")):
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)
    # "done" leaves the existing task times alone, "7" exits the closeout menu.
    queue = script_replies(crudo_bot, ctx, list(replies))
    await crudo_bot.get_command("crudoclose").callback(ctx, project_query=name)
    return queue, ctx


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='bug #6 open: re-running closeout resets closeout_status to "ready"')
async def test_crudoclose_keeps_paid_closeout_status(crudo_bot, make_ctx, script_replies, factories, db):
    project = factories.crudo_project(
        name="Test Deck Rail 51", status="closeout", closeout_status="paid",
        tasks_completed=2, actual_minutes=30,
    )

    await _run_crudoclose(crudo_bot, make_ctx, script_replies, "Test Deck Rail 51")

    assert _project_row(db, project)["closeout_status"] == "paid"


async def test_crudoclose_marks_finished_project_ready(crudo_bot, make_ctx, script_replies, factories, db):
    project = factories.crudo_project(
        name="Test Deck Rail 51", status="active", tasks_completed=2, actual_minutes=30,
    )

    unused, _ = await _run_crudoclose(crudo_bot, make_ctx, script_replies, "Test Deck Rail 51")

    assert unused == []
    row = _project_row(db, project)
    assert row["status"] == "closeout"
    assert row["closeout_status"] == "ready"


def _finished_project(factories):
    return factories.crudo_project(
        name="Test Deck Rail 51", status="active", tasks_completed=2, actual_minutes=30,
    )


async def test_closeout_invoice_reasks_on_unreadable_amount(crudo_bot, make_ctx, script_replies, factories, db):
    project = _finished_project(factories)

    unused, ctx = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "2", "abc", "$1,250.00", "7"],
    )

    assert unused == []
    assert "couldn't read that amount" in ctx.sent_text
    row = _project_row(db, project)
    assert float(row["invoice_amount"]) == 1250
    assert row["closeout_status"] == "payment_pending"


async def test_closeout_invoice_back_saves_nothing(crudo_bot, make_ctx, script_replies, factories, db):
    project = _finished_project(factories)

    unused, ctx = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "2", "abc", "back", "7"],
    )

    assert unused == []
    assert "No invoice saved." in ctx.sent_text
    row = _project_row(db, project)
    assert row["invoice_amount"] is None
    assert row["invoice_sent_at"] is None
    assert row["closeout_status"] == "ready"


async def test_closeout_payment_reasks_on_unreadable_amount(crudo_bot, make_ctx, script_replies, factories, db):
    project = _finished_project(factories)

    unused, ctx = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "3", "1,25o", "1250", "7"],
    )

    assert unused == []
    assert "couldn't read that amount" in ctx.sent_text
    row = _project_row(db, project)
    assert float(row["amount_collected"]) == 1250
    assert row["closeout_status"] == "paid"


async def test_closeout_payment_gives_up_after_three_bad_amounts(crudo_bot, make_ctx, script_replies, factories, db):
    project = _finished_project(factories)

    unused, ctx = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "3", "abc", "def", "ghi", "7"],
    )

    assert unused == []
    assert "No payment saved." in ctx.sent_text
    row = _project_row(db, project)
    assert row["amount_collected"] is None
    assert row["paid_at"] is None


async def test_closeout_followup_reasks_on_bad_date(crudo_bot, make_ctx, script_replies, factories, db):
    project = _finished_project(factories)

    unused, ctx = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "5", "Second chair", "2031-02-30", "2031-02-01", "7"],
    )

    assert unused == []
    assert "couldn't read that date" in ctx.sent_text
    contact = db.table("chisme_contacts").select("next_followup_date").eq("id", project["contact_id"]).execute().data[0]
    assert contact["next_followup_date"] == "2031-02-01"


async def test_closeout_followup_skip_saves_without_date(crudo_bot, make_ctx, script_replies, factories, db):
    project = _finished_project(factories)

    unused, ctx = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "5", "Second chair", "skip", "7"],
    )

    assert unused == []
    assert "Sent that future customer follow-up back to Chisme" in ctx.sent_text
    contact = db.table("chisme_contacts").select("next_followup_date").eq("id", project["contact_id"]).execute().data[0]
    assert contact["next_followup_date"] is None


async def test_closeout_followup_back_saves_nothing(crudo_bot, make_ctx, script_replies, factories, db):
    project = _finished_project(factories)

    unused, ctx = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "5", "Second chair", "next friday", "back", "7"],
    )

    assert unused == []
    assert "No follow-up saved." in ctx.sent_text
    contact = db.table("chisme_contacts").select("next_action").eq("id", project["contact_id"]).execute().data[0]
    assert contact["next_action"] != "Second chair"
