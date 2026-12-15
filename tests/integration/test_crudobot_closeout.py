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


async def test_crudoclose_keeps_payment_pending_closeout_status(crudo_bot, make_ctx, script_replies, factories, db):
    project = factories.crudo_project(
        name="Test Deck Rail 51", status="closeout", closeout_status="payment_pending",
        tasks_completed=2, actual_minutes=30,
    )

    unused, _ = await _run_crudoclose(crudo_bot, make_ctx, script_replies, "Test Deck Rail 51")

    assert unused == []
    row = _project_row(db, project)
    assert row["status"] == "closeout"
    assert row["closeout_status"] == "payment_pending"


async def test_crudoclose_keeps_completed_project_closed(crudo_bot, make_ctx, script_replies, factories, db):
    project = factories.crudo_project(
        name="Test Deck Rail 51", status="completed", closeout_status="completed",
        tasks_completed=2, actual_minutes=30,
    )

    await _run_crudoclose(crudo_bot, make_ctx, script_replies, "Test Deck Rail 51")

    row = _project_row(db, project)
    assert row["status"] == "completed"
    assert row["closeout_status"] == "completed"


async def test_crudoproject_start_closeout_keeps_paid_status(crudo_bot, make_ctx, script_replies, factories, db):
    contact = factories.chisme_contact("Test Railing Unique Contact")
    project = factories.crudo_project(
        name="Test Deck Rail 51", status="closeout", closeout_status="paid",
        contact_id=contact["id"], tasks_completed=2, actual_minutes=30,
    )
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)
    # "open" picks the single project, "4" starts closeout, "done" leaves the task
    # times alone, "7" exits the closeout menu.
    unused = script_replies(crudo_bot, ctx, ["open", "4", "done", "7"])

    await crudo_bot.get_command("crudoproject").callback(
        ctx, customer_query="Test Railing Unique Contact"
    )

    assert unused == []
    assert _project_row(db, project)["closeout_status"] == "paid"
    assert "already in closeout" in ctx.sent_text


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
        ["done", "2", "1250", "3", "1,25o", "1250", "7"],
    )

    assert unused == []
    assert "couldn't read that amount" in ctx.sent_text
    row = _project_row(db, project)
    assert float(row["amount_collected"]) == 1250
    assert row["closeout_status"] == "paid"


async def test_closeout_partial_payment_stays_pending(crudo_bot, make_ctx, script_replies, factories, db):
    project = _finished_project(factories)

    unused, ctx = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "2", "1000", "3", "400", "7"],
    )

    assert unused == []
    row = _project_row(db, project)
    assert float(row["amount_collected"]) == 400
    assert row["closeout_status"] == "payment_pending"
    assert row["paid_at"] is None
    assert "$600.00 still owed" in ctx.sent_text


async def test_closeout_payments_add_up_to_paid(crudo_bot, make_ctx, script_replies, factories, db):
    project = _finished_project(factories)

    unused, ctx = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "2", "1000", "3", "400", "3", "600", "7"],
    )

    assert unused == []
    row = _project_row(db, project)
    assert float(row["amount_collected"]) == 1000
    assert row["closeout_status"] == "paid"
    assert row["paid_at"] is not None


async def test_closeout_payment_before_invoice_is_paid_once_invoice_is_covered(
    crudo_bot, make_ctx, script_replies, factories, db,
):
    project = _finished_project(factories)

    unused, ctx = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "3", "1250", "2", "1250", "7"],
    )

    assert unused == []
    row = _project_row(db, project)
    assert float(row["amount_collected"]) == 1250
    assert row["closeout_status"] == "paid"
    assert row["paid_at"] is not None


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


FOLLOWUP_TODAY = "2031-01-15"
SUMMARY = "Repeat client, two dogs"


@pytest.fixture
def chisme_today(bot_modules, monkeypatch):
    # Chismebot stamps note_date with naive local date.today(); pin it so nothing reads the wall clock.
    monkeypatch.setattr(bot_modules["chismebot"], "today_date", lambda: FOLLOWUP_TODAY)


def _followup_project(factories, **contact_fields):
    contact = factories.chisme_contact("Test Deck Rail 51 Contact", chisme_summary=SUMMARY, **contact_fields)
    return factories.crudo_project(
        name="Test Deck Rail 51", status="active", contact_id=contact["id"],
        tasks_completed=2, actual_minutes=30,
    )


def _contact_row(db, project):
    return db.table("chisme_contacts").select("*").eq("id", project["contact_id"]).execute().data[0]


def _followup_notes(db, project):
    return (
        db.table("chisme_notes").select("*")
        .eq("contact_id", project["contact_id"]).eq("note_type", "crudo_followup")
        .execute().data
    )


async def test_closeout_future_followup_keeps_chisme_summary(
        crudo_bot, make_ctx, script_replies, factories, db, chisme_today):
    project = _followup_project(factories)

    unused, _ = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "5", "Second origami chair for Christmas", "2031-02-01", "7"],
    )

    assert unused == []
    contact = _contact_row(db, project)
    assert contact["chisme_summary"] == SUMMARY
    assert contact["next_action"] == "Second origami chair for Christmas"
    assert contact["next_followup_date"] == "2031-02-01"
    assert contact["next_contact_date"] == "2031-02-01"


async def test_closeout_future_followup_adds_dated_note(
        crudo_bot, make_ctx, script_replies, factories, db, chisme_today):
    project = _followup_project(factories)

    await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "5", "Second origami chair for Christmas", "2031-02-01", "7"],
    )

    notes = _followup_notes(db, project)
    assert len(notes) == 1
    note = notes[0]
    journal = db.table("chisme_journals").select("id").eq("contact_id", project["contact_id"]).execute().data
    assert note["journal_id"] is not None
    assert note["journal_id"] == journal[0]["id"]
    assert note["note_date"] == FOLLOWUP_TODAY
    assert "Second origami chair for Christmas" in note["note_text"]
    assert "Test Deck Rail 51" in note["note_text"]
    assert "2031-02-01" in note["note_text"]
    assert note["created_by"]


async def test_closeout_future_followup_skip_date_keeps_dates(
        crudo_bot, make_ctx, script_replies, factories, db, chisme_today):
    project = _followup_project(factories, next_followup_date="2031-03-01")

    unused, _ = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "5", "Second origami chair for Christmas", "skip", "7"],
    )

    assert unused == []
    contact = _contact_row(db, project)
    assert contact["chisme_summary"] == SUMMARY
    assert contact["next_followup_date"] == "2031-03-01"
    notes = _followup_notes(db, project)
    assert len(notes) == 1
    assert "Follow up" not in notes[0]["note_text"]


async def test_closeout_future_followup_blank_note_saves_nothing(
        crudo_bot, make_ctx, script_replies, factories, db, chisme_today):
    project = _followup_project(factories, next_action="Call about the gate")

    unused, ctx = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "5", "", "7"],
    )

    assert unused == []
    assert "No follow-up saved." in ctx.sent_text
    assert _contact_row(db, project)["next_action"] == "Call about the gate"
    assert _followup_notes(db, project) == []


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
    # "done" keeps the task times, "6" closes, "skip" leaves no closeout note.
    queue, ctx = await _run_crudoclose(crudo_bot, make_ctx, script_replies, name, ["done", "6", "skip"])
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


async def test_closeout_payment_from_stale_snapshot_adds_to_the_newer_total(crudo_bot, factories, db):
    from bots import crudobot

    project = _finished_project(factories)
    db.table("crudo_projects").update({"invoice_amount": 1000}).eq("id", project["id"]).execute()
    stale = _project_row(db, project)
    # Another closeout records $400 after this one read the project.
    db.table("crudo_projects").update({"amount_collected": 400}).eq("id", project["id"]).execute()

    saved = crudobot.save_payment(stale, 600)

    assert float(saved["amount_collected"]) == 1000
    row = _project_row(db, project)
    assert float(row["amount_collected"]) == 1000
    assert row["closeout_status"] == "paid"


async def test_closeout_invoice_from_stale_snapshot_sees_the_newer_payment(crudo_bot, factories, db):
    from bots import crudobot

    project = _finished_project(factories)
    stale = _project_row(db, project)
    # Another closeout records the full $1250 after this one read the project.
    db.table("crudo_projects").update({"amount_collected": 1250}).eq("id", project["id"]).execute()

    saved = crudobot.save_invoice_sent(stale, 1250)

    assert saved["closeout_status"] == "paid"
    row = _project_row(db, project)
    assert float(row["invoice_amount"]) == 1250
    assert row["closeout_status"] == "paid"
    assert row["paid_at"] is not None


async def test_closeout_payment_error_says_it_may_be_saved(
    crudo_bot, make_ctx, script_replies, factories, db, monkeypatch,
):
    from bots import crudobot

    _finished_project(factories)

    def landed_then_failed(project, amount):
        raise TimeoutError("read timed out")

    monkeypatch.setattr(crudobot, "save_payment", landed_then_failed)

    unused, ctx = await _run_crudoclose(
        crudo_bot, make_ctx, script_replies, "Test Deck Rail 51",
        ["done", "3", "400", "7"],
    )

    assert unused == []
    assert "It may already be saved" in ctx.sent_text
    assert "check **Collected**" in ctx.sent_text
