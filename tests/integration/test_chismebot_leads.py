# ABOUTME: Regression tests for bug #10: lead notes reach the customer card when a lead is linked,
# ABOUTME: unlinked leads stay in the inbox, !lead capture is saved as it is typed, and a close reason that fails to save keeps the lead open (#381).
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


async def test_in_progress_capture_stays_hidden_after_a_restart(chismebot, chisme_bot, ctx, db):
    # Bug #382: the capture's ownership lives on the row, so another process (or this one after a restart,
    # which loses lead_sessions) still sees that somebody is typing it.
    await chisme_bot.get_command("lead").callback(ctx, raw="restart probe")
    chismebot.lead_sessions.clear()

    assert [r for r in chismebot.get_unprocessed_leads() if r["raw_notes"] == "restart probe"] == []


async def test_finished_capture_is_offered_in_the_inbox(chismebot, chisme_bot, ctx, say, db):
    await chisme_bot.get_command("lead").callback(ctx, raw="finished probe")
    await say("done")

    rows = _rows(db, "chisme_leads", captured_by="tester")
    assert rows[0]["capture_open_until"] is None
    assert [r["raw_notes"] for r in chismebot.get_unprocessed_leads() if r["raw_notes"] == "finished probe"]


async def test_capture_open_elsewhere_cannot_be_picked_from_the_inbox(chismebot, chisme_bot, ctx, say, db, factories):
    lead = factories.chisme_lead(raw_notes="race probe", status="unprocessed")
    await chisme_bot.get_command("leads").callback(ctx)
    # Another process starts typing into the same lead after the inbox was listed.
    db.table("chisme_leads").update({"capture_open_until": "2999-01-01T00:00:00+00:00"}).eq("id", lead["id"]).execute()
    position = next(
        line.split("**")[1].rstrip(".")
        for line in str(ctx.channel.sent[-1]).splitlines()
        if line.startswith("**") and "race probe" in line
    )

    reply = await say(position)

    assert "still being captured" in reply
    assert AUTHOR_ID not in chismebot.lead_processing_sessions


async def test_failed_card_copy_leaves_lead_unlinked_and_retryable(chismebot, db, factories, monkeypatch):
    card = factories.chisme_contact("Chisme Probe Hotel")
    lead = factories.chisme_lead(raw_notes="porch rail", status="unprocessed")
    with monkeypatch.context() as broken:
        broken.setattr(chismebot, "insert_journal_note", lambda *a, **k: None)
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
    monkeypatch.setattr(chismebot, "insert_journal_note", lambda *a, **k: None)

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


async def test_idle_capture_is_offered_for_processing_again(chismebot, chisme_bot, ctx, db):
    await chisme_bot.get_command("lead").callback(ctx, raw="walked away probe")
    lead_id = chismebot.lead_sessions[AUTHOR_ID]["lead_id"]
    # The owner went quiet for longer than CAPTURE_IDLE_SECONDS: the capture's hold on the row has run out.
    db.table("chisme_leads").update({"capture_open_until": "2000-01-01T00:00:00+00:00"}).eq("id", lead_id).execute()

    assert [r for r in chismebot.get_unprocessed_leads() if r["raw_notes"] == "walked away probe"]


async def test_capture_insert_retry_reuses_the_row(chismebot, db):
    session = {"notes": ["retry probe"], "started_at": "2031-01-15T10:00:00"}
    chismebot.save_lead_capture(session, "tester")
    session.pop("lead_saved")  # the answer to the first insert was lost, so the session never learned it landed

    session["notes"].append("more")
    chismebot.save_lead_capture(session, "tester")

    rows = _rows(db, "chisme_leads", captured_by="tester")
    assert [r["raw_notes"] for r in rows] == ["retry probe\nmore"]
    assert rows[0]["id"] == session["lead_id"]


async def test_link_retry_after_copy_without_link_does_not_duplicate(chismebot, db, factories, monkeypatch):
    card = factories.chisme_contact("Chisme Probe Kilo")
    lead = factories.chisme_lead(raw_notes="shed door", status="unprocessed")
    with monkeypatch.context() as broken:
        broken.setattr(chismebot, "now_iso", _fail_after_copy(chismebot))  # copied, then the link write fails
        with pytest.raises(RuntimeError):
            chismebot.link_lead_to_contact(lead, card)

    chismebot.link_lead_to_contact(lead, card)

    assert len(_rows(db, "chisme_notes", contact_id=card["id"])) == 1
    assert _rows(db, "chisme_leads", id=lead["id"])[0]["contact_id"] == card["id"]


def _fail_after_copy(chismebot):
    """A now_iso that works for add_note's contact update, then raises on the next write (bug #385)."""
    calls = []
    real = chismebot.now_iso

    def now_iso():
        calls.append(1)
        if len(calls) > 1:
            raise RuntimeError("timeout")
        return real()

    return now_iso


async def test_leads_with_identical_notes_each_copy_to_the_card(chismebot, db, factories):
    card = factories.chisme_contact("Chisme Probe November")
    first = factories.chisme_lead(raw_notes="fence repair", status="unprocessed")
    second = factories.chisme_lead(raw_notes="fence repair", status="unprocessed")

    chismebot.link_lead_to_contact(first, card)
    chismebot.link_lead_to_contact(second, card)

    notes = _rows(db, "chisme_notes", contact_id=card["id"], note_type="lead")
    assert sorted(n["source_lead_id"] for n in notes) == sorted([first["id"], second["id"]])


async def test_note_retry_after_restart_does_not_duplicate_card_note(chismebot, db, factories, monkeypatch):
    card = factories.chisme_contact("Chisme Probe Oscar")
    lead = factories.chisme_lead(raw_notes="gutter", status="unprocessed", contact_id=card["id"])
    with monkeypatch.context() as broken:
        def boom(*a, **k):
            raise RuntimeError("timeout")
        broken.setattr(chismebot, "append_lead_note", boom)
        with pytest.raises(RuntimeError):
            chismebot.record_lead_note(lead, "left voicemail", "Contact outcome")
    # A restart loses everything in memory, so the retry starts from a fresh copy of the lead row.
    chismebot.record_lead_note(dict(lead), "left voicemail", "Contact outcome")

    assert len(_rows(db, "chisme_notes", contact_id=card["id"], note_type="lead")) == 1


async def test_note_retry_after_card_update_failed_does_not_duplicate_card_note(chismebot, db, factories, monkeypatch):
    card = factories.chisme_contact("Chisme Probe Papa")
    lead = factories.chisme_lead(raw_notes="soffit", status="unprocessed", contact_id=card["id"])
    with monkeypatch.context() as broken:
        def boom():
            raise RuntimeError("timeout")
        broken.setattr(chismebot, "now_iso", boom)  # the note lands, then the card update fails
        with pytest.raises(RuntimeError):
            chismebot.record_lead_note(lead, "quoted", "Contact outcome")

    chismebot.record_lead_note(lead, "quoted", "Contact outcome")

    assert len(_rows(db, "chisme_notes", contact_id=card["id"], note_type="lead")) == 1
    assert "quoted" in _rows(db, "chisme_leads", id=lead["id"])[0]["raw_notes"]
    assert _rows(db, "chisme_contacts", id=card["id"])[0]["last_outcome"] == "Contact outcome: quoted"


async def test_copy_stored_by_a_concurrent_caller_counts_as_saved(chismebot, db, factories, monkeypatch):
    card = factories.chisme_contact("Chisme Probe Romeo")
    lead = factories.chisme_lead(raw_notes="awning", status="unprocessed")
    text = "Lead notes:\nawning"
    real = chismebot.ensure_journal

    def racing_ensure_journal(contact_id):
        journal = real(contact_id)
        # Another flow stores the same copy between this caller's lookup and its insert.
        chismebot.insert_journal_note(journal, contact_id, text, "other", "lead",
                                      (lead["id"], chismebot.lead_copy_key("link", text)))
        return journal

    monkeypatch.setattr(chismebot, "ensure_journal", racing_ensure_journal)

    chismebot.link_lead_to_contact(lead, card)

    assert len(_rows(db, "chisme_notes", contact_id=card["id"])) == 1
    assert _rows(db, "chisme_leads", id=lead["id"])[0]["contact_id"] == card["id"]


async def test_same_note_sent_again_after_it_saved_is_added_again(chismebot, db, factories):
    card = factories.chisme_contact("Chisme Probe Quebec")
    lead = factories.chisme_lead(raw_notes="siding", status="unprocessed", contact_id=card["id"])

    chismebot.record_lead_note(lead, "no answer", "Contact outcome")
    chismebot.record_lead_note(lead, "no answer", "Contact outcome")

    assert len(_rows(db, "chisme_notes", contact_id=card["id"], note_type="lead")) == 2


async def test_note_retry_after_lead_write_failed_does_not_duplicate_card_note(chismebot, db, factories, monkeypatch):
    card = factories.chisme_contact("Chisme Probe Lima")
    lead = factories.chisme_lead(raw_notes="deck", status="unprocessed", contact_id=card["id"])
    real = chismebot.append_lead_note
    with monkeypatch.context() as broken:
        def boom(*a, **k):
            raise RuntimeError("timeout")
        broken.setattr(chismebot, "append_lead_note", boom)
        with pytest.raises(RuntimeError):
            chismebot.record_lead_note(lead, "called back", "Contact outcome")
    assert chismebot.append_lead_note is real

    chismebot.record_lead_note(lead, "called back", "Contact outcome")

    assert len(_rows(db, "chisme_notes", contact_id=card["id"], note_type="lead")) == 1
    assert "called back" in _rows(db, "chisme_leads", id=lead["id"])[0]["raw_notes"]


async def test_concurrent_note_writes_share_one_journal(chismebot, db, factories):
    from concurrent.futures import ThreadPoolExecutor

    card = factories.chisme_contact("Chisme Probe Mike")
    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(lambda i: chismebot.ensure_journal(card["id"]), range(6)))

    assert len(_rows(db, "chisme_journals", contact_id=card["id"])) == 1


async def test_concurrent_callback_promotion_makes_one_opportunity(chismebot, db, factories):
    from concurrent.futures import ThreadPoolExecutor

    card = factories.chisme_contact("Chisme Probe November")
    lead = factories.chisme_lead(raw_notes="callback probe", status="unprocessed", contact_id=card["id"])
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda i: chismebot.promote_lead_to_opportunity(chismebot.get_lead_by_id(lead["id"]), "Callback"), range(4)))

    assert len(_rows(db, "chisme_opportunities", lead_id=lead["id"])) == 1


def _break_lead_note_save(chismebot, monkeypatch):
    def boom(*args, **kwargs):
        raise RuntimeError("lead write failed")

    monkeypatch.setattr(chismebot, "append_lead_note", boom)


async def test_failed_close_reason_save_keeps_lead_open(chismebot, chisme_bot, ctx, say, db, factories, monkeypatch):
    lead = factories.chisme_lead(raw_notes="porch light, never called back", status="unprocessed")
    await _open_lead_menu(chisme_bot, ctx, say, lead)
    await say("8")
    _break_lead_note_save(chismebot, monkeypatch)

    reply = await say("1")

    assert "couldn't save that note" in reply
    assert _rows(db, "chisme_leads", id=lead["id"])[0]["status"] == "unprocessed"
    assert chismebot.lead_processing_sessions[AUTHOR_ID]["step"] == "close_reason"


async def test_failed_custom_close_reason_save_keeps_lead_open(chismebot, chisme_bot, ctx, say, db, factories, monkeypatch):
    lead = factories.chisme_lead(raw_notes="fence stain, moved away", status="unprocessed")
    await _open_lead_menu(chisme_bot, ctx, say, lead)
    await say("8")
    await say("6")
    _break_lead_note_save(chismebot, monkeypatch)

    reply = await say("Customer moved out of state")

    assert "couldn't save that note" in reply
    assert _rows(db, "chisme_leads", id=lead["id"])[0]["status"] == "unprocessed"
    assert chismebot.lead_processing_sessions[AUTHOR_ID]["step"] == "close_custom_reason"


async def test_close_reason_retry_after_failed_save_closes_lead(chismebot, chisme_bot, ctx, say, db, factories, monkeypatch):
    lead = factories.chisme_lead(raw_notes="drywall patch, duplicate", status="unprocessed")
    await _open_lead_menu(chisme_bot, ctx, say, lead)
    await say("8")
    with monkeypatch.context() as broken:
        _break_lead_note_save(chismebot, broken)
        await say("4")

    reply = await say("4")

    assert "Lead removed from the inbox" in reply
    row = _rows(db, "chisme_leads", id=lead["id"])[0]
    assert row["status"] == "closed"
    assert "Lead closed: Duplicate" in row["raw_notes"]
    assert AUTHOR_ID not in chismebot.lead_processing_sessions


async def test_close_reason_on_linked_lead_lands_on_card(chismebot, chisme_bot, ctx, say, db, factories):
    card = factories.chisme_contact("Chisme Probe Kilo")
    lead = factories.chisme_lead(raw_notes="roof leak, went cold", status="unprocessed", contact_id=card["id"])
    await _open_lead_menu(chisme_bot, ctx, say, lead)
    await say("8")

    await say("1")

    assert _rows(db, "chisme_leads", id=lead["id"])[0]["status"] == "closed"
    notes = _rows(db, "chisme_notes", contact_id=card["id"])
    assert [(n["note_type"], n["note_text"]) for n in notes] == [
        ("lead", "Lead closed: Not responding / went cold"),
    ]


async def test_close_retry_after_failed_close_does_not_duplicate_reason(chismebot, chisme_bot, ctx, say, db, factories, monkeypatch):
    card = factories.chisme_contact("Chisme Probe Lima")
    lead = factories.chisme_lead(raw_notes="tile backsplash, hired someone", status="unprocessed", contact_id=card["id"])
    await _open_lead_menu(chisme_bot, ctx, say, lead)
    await say("8")

    def boom(*args, **kwargs):
        raise RuntimeError("close failed")

    with monkeypatch.context() as broken:
        broken.setattr(chismebot, "close_lead_with_reason", boom)
        failed = await say("5")
    assert "reason is saved, but the lead is still in the inbox" in failed
    assert _rows(db, "chisme_leads", id=lead["id"])[0]["status"] == "unprocessed"

    reply = await say("5")

    assert "Lead removed from the inbox" in reply
    row = _rows(db, "chisme_leads", id=lead["id"])[0]
    assert row["status"] == "closed"
    assert row["raw_notes"].count("Lead closed: Already handled elsewhere") == 1
    notes = _rows(db, "chisme_notes", contact_id=card["id"])
    assert [n["note_text"] for n in notes] == ["Lead closed: Already handled elsewhere"]
