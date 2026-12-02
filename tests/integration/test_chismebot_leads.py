# ABOUTME: Regression tests for bug #10: lead notes reach the customer card when a lead is linked,
# ABOUTME: unlinked leads stay in the inbox, and !lead capture is saved to Supabase as it is typed.
import pytest

from .fakes import FakeMessage, FakeOpenAI, get_listener

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

AUTHOR_ID = 900000000000000010
CHANNEL_ID = 910000000000000010
TODAY = "2031-01-15"
SUMMARY = "Fake synthesized summary"


@pytest.fixture
def chismebot(bot_modules, monkeypatch):
    module = bot_modules["chismebot"]
    # The helpers stamp rows with naive local time; pin it so nothing depends on the wall clock.
    monkeypatch.setattr(module, "today_date", lambda: TODAY)
    monkeypatch.setattr(module, "now_iso", lambda: f"{TODAY}T10:00:00")
    monkeypatch.setattr(module, "client", FakeOpenAI(SUMMARY))
    return module


@pytest.fixture
def ctx(make_ctx):
    return make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)


@pytest.fixture
def say(chisme_bot, ctx):
    listener = get_listener(chisme_bot, "handle_cremove_session")

    async def send(text):
        await listener(FakeMessage(text, ctx.author, ctx.channel, ctx.guild))
        return str(ctx.channel.sent[-1])

    return send


def _rows(db, table, **eq):
    query = db.table(table).select("*")
    for column, value in eq.items():
        query = query.eq(column, value)
    return query.execute().data


async def _open_lead_menu(chisme_bot, ctx, say, lead):
    await chisme_bot.get_command("leads").callback(ctx)
    leads_text = str(ctx.channel.sent[-1])
    position = next(
        line.split("**")[1].rstrip(".")
        for line in leads_text.splitlines()
        if line.startswith("**") and (lead["raw_notes"] or "")[:20] in line
    )
    await say(position)


async def test_linking_lead_to_new_card_copies_notes(chismebot, chisme_bot, ctx, say, db, factories):
    lead = factories.chisme_lead(raw_notes="met Bob, wants a fence", status="unprocessed")
    await _open_lead_menu(chisme_bot, ctx, say, lead)

    await say("2")
    await say("new")
    await say("Bob Probe Ten")

    assert any("Customer card linked: **Bob Probe Ten**" in str(m) for m in ctx.channel.sent)
    contact_id = _rows(db, "chisme_leads", id=lead["id"])[0]["contact_id"]
    assert contact_id
    notes = _rows(db, "chisme_notes", contact_id=contact_id)
    assert [(n["note_type"], n["note_text"], n["created_by"]) for n in notes] == [
        ("lead", "Lead notes:\nmet Bob, wants a fence", "tester"),
    ]
    contact = _rows(db, "chisme_contacts", id=contact_id)[0]
    assert contact["chisme_summary"] == SUMMARY
    assert contact["last_contact_date"] == TODAY


async def test_linking_lead_to_existing_card_copies_notes(chismebot, chisme_bot, ctx, say, db, factories):
    card = factories.chisme_contact("Chisme Probe Foxtrot")
    lead = factories.chisme_lead(raw_notes="deck repair, sounds serious", status="unprocessed")
    await _open_lead_menu(chisme_bot, ctx, say, lead)

    await say("2")
    await say("Chisme Probe Foxtrot")

    assert _rows(db, "chisme_leads", id=lead["id"])[0]["contact_id"] == card["id"]
    notes = _rows(db, "chisme_notes", contact_id=card["id"])
    assert [(n["note_type"], n["note_text"]) for n in notes] == [
        ("lead", "Lead notes:\ndeck repair, sounds serious"),
    ]
    assert _rows(db, "chisme_contacts", id=card["id"])[0]["chisme_summary"] == SUMMARY


async def test_contact_outcome_on_linked_lead_lands_on_card(chismebot, chisme_bot, ctx, say, db, factories):
    card = factories.chisme_contact("Chisme Probe Golf")
    lead = factories.chisme_lead(raw_notes="gutter job", status="unprocessed", contact_id=card["id"])
    await _open_lead_menu(chisme_bot, ctx, say, lead)

    await say("1")
    await say("Called, site visit Friday")

    assert _rows(db, "chisme_leads", id=lead["id"])[0]["status"] == "closed"
    notes = _rows(db, "chisme_notes", contact_id=card["id"])
    assert [(n["note_type"], n["note_text"]) for n in notes] == [
        ("lead", "Contact outcome: Called, site visit Friday"),
    ]
    assert _rows(db, "chisme_contacts", id=card["id"])[0]["last_outcome"] == (
        "Contact outcome: Called, site visit Friday"
    )


async def test_unlinked_lead_cannot_leave_inbox(chismebot, chisme_bot, ctx, say, db, factories):
    lead = factories.chisme_lead(raw_notes="someone wants a shed", status="unprocessed")
    await _open_lead_menu(chisme_bot, ctx, say, lead)

    reply = await say("3")

    assert "isn't linked to a customer card yet" in reply
    assert chismebot.lead_processing_sessions[AUTHOR_ID]["step"] == "lead_menu"
    assert _rows(db, "chisme_opportunities", lead_id=lead["id"]) == []
    assert _rows(db, "chisme_leads", id=lead["id"])[0]["status"] == "unprocessed"


async def test_promote_refuses_unlinked_lead(chismebot, db, factories):
    lead = factories.chisme_lead(raw_notes="no phone, no email", status="unprocessed")

    assert chismebot.promote_lead_to_opportunity(lead, "Kitchen") is None

    assert _rows(db, "chisme_leads", id=lead["id"])[0]["status"] == "unprocessed"
    assert _rows(db, "chisme_opportunities", lead_id=lead["id"]) == []


async def test_lead_capture_saved_before_done(chismebot, chisme_bot, ctx, say, db):
    await chisme_bot.get_command("lead").callback(ctx, raw="met Hal Probe at the expo")
    await say("wants a carport")

    rows = _rows(db, "chisme_leads", captured_by="tester")
    assert len(rows) == 1
    assert rows[0]["status"] == "unprocessed"
    assert rows[0]["raw_notes"] == "met Hal Probe at the expo\nwants a carport"
    assert rows[0]["next_action"] == "Capture in progress"

    chismebot.lead_sessions.clear()

    assert len(_rows(db, "chisme_leads", id=rows[0]["id"])) == 1


async def test_lead_capture_done_finalizes_row(chismebot, chisme_bot, ctx, say, db):
    await chisme_bot.get_command("lead").callback(ctx, raw="met Ida Probe")
    await say("wants a patio")
    reply = await say("done")

    assert "Lead saved" in reply
    rows = _rows(db, "chisme_leads", captured_by="tester")
    assert len(rows) == 1
    assert rows[0]["raw_notes"] == "met Ida Probe\nwants a patio"
    assert rows[0]["next_action"] == "Process lead"
    assert AUTHOR_ID not in chismebot.lead_sessions


async def test_lead_capture_cancel_deletes_row(chismebot, chisme_bot, ctx, say, db):
    await chisme_bot.get_command("lead").callback(ctx, raw="throwaway probe")
    assert len(_rows(db, "chisme_leads", captured_by="tester")) == 1

    reply = await say("cancel")

    assert "Lead capture thrown away" in reply
    assert _rows(db, "chisme_leads", captured_by="tester") == []


async def test_restarting_lead_keeps_capture_in_inbox(chismebot, chisme_bot, ctx, say, db):
    await chisme_bot.get_command("lead").callback(ctx, raw="first lead probe")
    await chisme_bot.get_command("lead").callback(ctx, raw="second lead probe")

    rows = sorted(_rows(db, "chisme_leads", captured_by="tester"), key=lambda r: r["raw_notes"])
    assert [(r["raw_notes"], r["next_action"]) for r in rows] == [
        ("first lead probe", "Process lead"),
        ("second lead probe", "Capture in progress"),
    ]


async def test_in_progress_capture_is_hidden_from_the_inbox(chismebot, chisme_bot, ctx, db):
    await chisme_bot.get_command("lead").callback(ctx, raw="still typing probe")

    assert [r for r in chismebot.get_unprocessed_leads() if r["raw_notes"] == "still typing probe"] == []

    chismebot.lead_sessions.clear()  # a restart: the orphaned capture becomes processable

    assert [r["raw_notes"] for r in chismebot.get_unprocessed_leads() if r["raw_notes"] == "still typing probe"]


async def test_failed_card_copy_leaves_lead_unlinked_and_retryable(chismebot, db, factories, monkeypatch):
    card = factories.chisme_contact("Chisme Probe Hotel")
    lead = factories.chisme_lead(raw_notes="porch rail", status="unprocessed")
    with monkeypatch.context() as broken:
        broken.setattr(chismebot, "add_note", lambda *a, **k: None)
        with pytest.raises(RuntimeError):
            chismebot.link_lead_to_contact(lead, card)

    assert _rows(db, "chisme_leads", id=lead["id"])[0]["contact_id"] is None
    chismebot.link_lead_to_contact(lead, card)
    assert _rows(db, "chisme_leads", id=lead["id"])[0]["contact_id"] == card["id"]
    assert len(_rows(db, "chisme_notes", contact_id=card["id"])) == 1


async def test_relinking_same_card_does_not_duplicate_notes(chismebot, db, factories):
    card = factories.chisme_contact("Chisme Probe India")
    lead = factories.chisme_lead(raw_notes="mailbox post", status="unprocessed")

    chismebot.link_lead_to_contact(lead, card)
    chismebot.link_lead_to_contact(lead, card)

    assert len(_rows(db, "chisme_notes", contact_id=card["id"])) == 1


async def test_failed_note_save_keeps_processing_step(chismebot, chisme_bot, ctx, say, db, factories, monkeypatch):
    card = factories.chisme_contact("Chisme Probe Juliet")
    lead = factories.chisme_lead(raw_notes="gate latch", status="unprocessed", contact_id=card["id"])
    await _open_lead_menu(chisme_bot, ctx, say, lead)
    await say("1")
    monkeypatch.setattr(chismebot, "add_note", lambda *a, **k: None)

    reply = await say("Called, booked Tuesday")

    assert "couldn't save that note" in reply
    assert _rows(db, "chisme_leads", id=lead["id"])[0]["status"] == "unprocessed"
    assert chismebot.lead_processing_sessions[AUTHOR_ID]["step"] == "contact_outcome"


async def test_failed_capture_save_blocks_switching_commands(chismebot, chisme_bot, ctx, db, monkeypatch):
    await chisme_bot.get_command("lead").callback(ctx, raw="unsaved probe")
    session = chismebot.lead_sessions[AUTHOR_ID]
    session["notes"].append("second probe")
    monkeypatch.setattr(chismebot, "save_lead_capture", lambda *a, **k: None)

    await chisme_bot.get_command("leads").callback(ctx)

    assert "kept it open" in str(ctx.channel.sent[-1])
    assert chismebot.lead_sessions[AUTHOR_ID] is session
    assert AUTHOR_ID not in chismebot.lead_processing_sessions
