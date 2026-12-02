# ABOUTME: Regression tests for Crudobot closeout against the local Supabase stack.
# ABOUTME: Drives !crudoclose through its callback with a fake context and scripted replies.
import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

AUTHOR_ID = 900000000000000001
CHANNEL_ID = 910000000000000001


def _project_row(db, project):
    return db.table("crudo_projects").select("*").eq("id", project["id"]).execute().data[0]


async def _run_crudoclose(crudo_bot, make_ctx, script_replies, name):
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)
    # "done" leaves the existing task times alone, "7" exits the closeout menu.
    queue = script_replies(crudo_bot, ctx, ["done", "7"])
    await crudo_bot.get_command("crudoclose").callback(ctx, project_query=name)
    return queue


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

    unused = await _run_crudoclose(crudo_bot, make_ctx, script_replies, "Test Deck Rail 51")

    assert unused == []
    row = _project_row(db, project)
    assert row["status"] == "closeout"
    assert row["closeout_status"] == "ready"


def _closeable_project(factories, db, name, contact_id):
    project = factories.crudo_project(
        name=name, contact_id=contact_id, status="active", tasks_completed=2, actual_minutes=30,
    )
    db.table("crudo_projects").update({
        "invoice_sent_at": "2031-01-14T12:00:00+00:00",
        "invoice_amount": 100,
        "amount_collected": 100,
        "customer_followup_at": "2031-01-14T12:00:00+00:00",
    }).eq("id", project["id"]).execute()
    return project


def _put_in_oven(db, contact, burner):
    db.table("chisme_active").insert({
        "contact_id": contact["id"], "burner_position": burner, "active_reason": "test",
    }).execute()


def _oven_rows(db, contact):
    return db.table("chisme_active").select("*").eq("contact_id", contact["id"]).execute().data


async def _close_with_option_6(crudo_bot, make_ctx, script_replies, name):
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)
    # "done" keeps the task times, "6" closes, "skip" leaves no closeout note.
    queue = script_replies(crudo_bot, ctx, ["done", "6", "skip"])
    await crudo_bot.get_command("crudoclose").callback(ctx, project_query=name)
    assert queue == []
    return ctx


async def test_crudoclose_close_takes_last_job_customer_out_of_oven(
        crudo_bot, make_ctx, script_replies, factories, db):
    contact = factories.chisme_contact("Test Oven Closeout Contact")
    other = factories.chisme_contact("Test Oven Bystander")
    project = _closeable_project(factories, db, "Test Oven Close Job", contact["id"])
    _put_in_oven(db, contact, 1)
    _put_in_oven(db, other, 2)

    ctx = await _close_with_option_6(crudo_bot, make_ctx, script_replies, "Test Oven Close Job")

    assert _oven_rows(db, contact) == []
    assert len(_oven_rows(db, other)) == 1
    assert _project_row(db, project)["status"] == "completed"
    assert "left the Oven" in ctx.sent_text


async def test_crudoclose_close_keeps_customer_with_another_open_job_in_oven(
        crudo_bot, make_ctx, script_replies, factories, db):
    contact = factories.chisme_contact("Test Oven Closeout Contact")
    _closeable_project(factories, db, "Test Oven Close Job", contact["id"])
    factories.crudo_project(name="Test Oven Second Job", contact_id=contact["id"], status="active")
    _put_in_oven(db, contact, 1)

    ctx = await _close_with_option_6(crudo_bot, make_ctx, script_replies, "Test Oven Close Job")

    assert len(_oven_rows(db, contact)) == 1
    assert "Oven removal skipped" in ctx.sent_text
    assert "Test Oven Second Job" in ctx.sent_text


async def test_crudoclose_close_with_another_open_job_and_no_oven_row_claims_no_membership(
        crudo_bot, make_ctx, script_replies, factories, db):
    contact = factories.chisme_contact("Test Oven Closeout Contact")
    _closeable_project(factories, db, "Test Oven Close Job", contact["id"])
    factories.crudo_project(name="Test Oven Second Job", contact_id=contact["id"], status="active")

    ctx = await _close_with_option_6(crudo_bot, make_ctx, script_replies, "Test Oven Close Job")

    assert _oven_rows(db, contact) == []
    assert "Oven removal skipped" in ctx.sent_text
    assert "stays in the Oven" not in ctx.sent_text


async def test_crudoclose_close_bounds_open_job_list_in_confirmation(
        crudo_bot, make_ctx, script_replies, factories, db):
    contact = factories.chisme_contact("Test Oven Closeout Contact")
    _closeable_project(factories, db, "Test Oven Close Job", contact["id"])
    for i in range(8):
        factories.crudo_project(name=f"Test Oven Long Job {i} " + "x" * 300,
                                contact_id=contact["id"], status="active")

    ctx = await _close_with_option_6(crudo_bot, make_ctx, script_replies, "Test Oven Close Job")

    assert "and 3 more" in ctx.sent_text
    assert len(ctx.sent_text) < 2000


async def test_crudoclose_close_without_oven_row_says_so(
        crudo_bot, make_ctx, script_replies, factories, db):
    contact = factories.chisme_contact("Test Oven Closeout Contact")
    project = _closeable_project(factories, db, "Test Oven Close Job", contact["id"])

    ctx = await _close_with_option_6(crudo_bot, make_ctx, script_replies, "Test Oven Close Job")

    assert _project_row(db, project)["status"] == "completed"
    assert "wasn't in the Oven" in ctx.sent_text
    assert "left the Oven" not in ctx.sent_text


async def test_crudoclose_close_reports_oven_failure(
        crudo_bot, make_ctx, script_replies, factories, db, bot_modules, monkeypatch):
    contact = factories.chisme_contact("Test Oven Closeout Contact")
    project = _closeable_project(factories, db, "Test Oven Close Job", contact["id"])
    _put_in_oven(db, contact, 1)

    def boom(contact_id, closed_project_id):
        raise RuntimeError("boom")

    monkeypatch.setattr(bot_modules["crudobot"], "release_from_oven", boom, raising=False)

    ctx = await _close_with_option_6(crudo_bot, make_ctx, script_replies, "Test Oven Close Job")

    assert _project_row(db, project)["status"] == "completed"
    assert len(_oven_rows(db, contact)) == 1
    assert "couldn't take" in ctx.sent_text
    assert "!cremove" in ctx.sent_text


async def test_crudoclose_reclosing_completed_job_leaves_oven_row_alone(
        crudo_bot, make_ctx, script_replies, factories, db):
    contact = factories.chisme_contact("Test Oven Closeout Contact")
    project = _closeable_project(factories, db, "Test Oven Close Job", contact["id"])
    db.table("crudo_projects").update({
        "status": "completed",
        "closeout_notes": "Original closeout note",
        "completed_at": "2031-01-10T12:00:00+00:00",
    }).eq("id", project["id"]).execute()
    _put_in_oven(db, contact, 1)

    ctx = await _close_with_option_6(crudo_bot, make_ctx, script_replies, "Test Oven Close Job")

    row = _project_row(db, project)
    assert row["closeout_notes"] == "Original closeout note"
    assert row["completed_at"].startswith("2031-01-10T12:00:00")
    assert len(_oven_rows(db, contact)) == 1
    assert "left the Oven" not in ctx.sent_text
    assert "already closed" in ctx.sent_text
