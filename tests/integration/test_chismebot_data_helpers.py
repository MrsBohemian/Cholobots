# ABOUTME: Pins what Chismebot's contact, journal, oven and lead helpers read and write in Supabase.
# ABOUTME: Runs against the local stack; the OpenAI client is faked, so no request leaves the machine.
import pytest

from .fakes import FakeOpenAI

pytestmark = pytest.mark.integration

NO_ID = "00000000-0000-0000-0000-000000000000"


TODAY = "2031-01-15"


@pytest.fixture
def chismebot(bot_modules, monkeypatch):
    module = bot_modules["chismebot"]
    # The helpers stamp rows with naive local time; pin it so nothing depends on the wall clock.
    monkeypatch.setattr(module, "today_date", lambda: TODAY)
    monkeypatch.setattr(module, "now_iso", lambda: f"{TODAY}T10:00:00")
    return module


def _rows(db, table, **eq):
    query = db.table(table).select("*")
    for column, value in eq.items():
        query = query.eq(column, value)
    return query.execute().data


def test_find_contacts_matches_phone_digits_then_name(chismebot, factories):
    alpha = factories.chisme_contact("Chisme Probe Alpha", phone="2105550191")
    beta = factories.chisme_contact("Chisme Probe Beta")

    assert [c["id"] for c in chismebot.find_contacts("(210) 555-0191")] == [alpha["id"]]
    assert [c["id"] for c in chismebot.find_contacts("probe beta")] == [beta["id"]]
    assert chismebot.find_contacts("  ") == []


def test_create_contact_stub_inserts_placeholder_and_journal(chismebot, db):
    contact = chismebot.create_contact_stub("Chisme Probe Gamma", "call 210-555-0199")

    assert contact["name"] == "Chisme Probe Gamma"
    assert contact["phone"] == "2105550199"
    assert contact["status"] == "lead"
    assert contact["hotlist_temperature"] == 50
    assert contact["pipeline_stage"] == "New Lead"
    assert contact["source"] == "chismebot"
    stored = _rows(db, "chisme_contacts", id=contact["id"])
    assert stored == [contact]
    assert len(_rows(db, "chisme_journals", contact_id=contact["id"])) == 1


def test_ensure_journal_is_idempotent_and_get_journal_returns_newest_first(chismebot, db, factories):
    contact = factories.chisme_contact("Chisme Probe Journal")

    first = chismebot.ensure_journal(contact["id"])
    second = chismebot.ensure_journal(contact["id"])

    assert first["id"] == second["id"]
    assert len(_rows(db, "chisme_journals", contact_id=contact["id"])) == 1
    for day in ("01", "02"):
        db.table("chisme_notes").insert({
            "journal_id": first["id"],
            "contact_id": contact["id"],
            "note_text": f"note {day}",
            "created_at": f"2031-01-{day}T10:00:00+00:00",
        }).execute()

    journal, notes = chismebot.get_journal(contact["id"])

    assert journal["id"] == first["id"]
    assert [n["note_text"] for n in notes] == ["note 02", "note 01"]


def test_add_note_writes_note_and_updates_contact(chismebot, db, factories, monkeypatch):
    fake = FakeOpenAI("Summary v2")
    monkeypatch.setattr(chismebot, "client", fake)
    contact = factories.chisme_contact("Chisme Probe Notes")
    text = "Follow up 2031-02-01, cell 210-555-0193"

    note = chismebot.add_note(contact, text, created_by="tester")

    assert note["note_type"] == "chisme"
    assert note["journal_id"]
    assert note["created_by"] == "tester"
    row = _rows(db, "chisme_contacts", id=contact["id"])[0]
    assert row["chisme_summary"] == "Summary v2"
    assert row["last_outcome"] == text
    assert row["next_followup_date"] == "2031-02-01"
    assert row["next_contact_date"] == "2031-02-01"
    assert row["phone"] == "2105550193"
    assert row["last_contact_date"] == TODAY
    assert _rows(db, "chisme_notes", id=note["id"])[0]["note_date"] == TODAY
    assert len(fake.calls) == 1


def test_add_note_keeps_summary_for_system_events(chismebot, db, factories, monkeypatch):
    fake = FakeOpenAI("Should not be written")
    monkeypatch.setattr(chismebot, "client", fake)
    contact = factories.chisme_contact("Chisme Probe System Event", chisme_summary="Repeat client")

    note = chismebot.add_note(contact, "Callback scheduled for 2031-02-01.", created_by="tester", note_type="callback")

    assert note["note_type"] == "callback"
    row = _rows(db, "chisme_contacts", id=contact["id"])[0]
    assert row["chisme_summary"] == "Repeat client"
    assert row["last_outcome"] == "Callback scheduled for 2031-02-01."
    assert row["next_followup_date"] == "2031-02-01"
    assert fake.calls == []
    assert fake.calls[0]["model"] == "gpt-5-mini"


def test_set_active_upserts_and_next_burner_skips_used(chismebot, db, factories):
    db.table("chisme_active").delete().neq("id", NO_ID).execute()
    contact = factories.chisme_contact("Chisme Probe Oven")

    chismebot.set_active(contact, "hot", burner_position=1)
    chismebot.set_active(contact, "hot", burner_position=1)

    rows = _rows(db, "chisme_active", contact_id=contact["id"])
    assert len(rows) == 1
    assert rows[0]["burner_position"] == 1
    assert chismebot.next_available_burner() == 2
    assert chismebot.get_active()[0]["chisme_contacts"]["name"] == "Chisme Probe Oven"


def test_unprocessed_leads_and_lookup_by_id(chismebot, factories):
    later = factories.chisme_lead(raw_notes="later", status="unprocessed", captured_at="2031-01-02T10:00:00+00:00")
    earlier = factories.chisme_lead(raw_notes="earlier", status="unprocessed", captured_at="2031-01-01T10:00:00+00:00")
    factories.chisme_lead(raw_notes="done", status="processed", captured_at="2031-01-03T10:00:00+00:00")

    leads = chismebot.get_unprocessed_leads()

    assert [lead["id"] for lead in leads] == [earlier["id"], later["id"]]
    assert chismebot.get_lead_by_id(earlier["id"])["raw_notes"] == "earlier"
    assert chismebot.get_lead_by_id(NO_ID) is None


def test_try_link_lead_links_unique_phone_match_and_copies_notes(chismebot, db, factories, monkeypatch):
    monkeypatch.setattr(chismebot, "client", FakeOpenAI("Summary from lead"))
    delta = factories.chisme_contact("Chisme Probe Delta", phone="2105550177")
    lead = factories.chisme_lead(raw_notes="Called from +1 (210) 555-0177", status="unprocessed",
                                 captured_by="capturer")

    linked = chismebot.try_link_lead_to_existing_contact(lead)

    assert linked["contact_id"] == delta["id"]
    assert _rows(db, "chisme_leads", id=lead["id"])[0]["contact_id"] == delta["id"]
    notes = _rows(db, "chisme_notes", contact_id=delta["id"])
    assert [(n["note_type"], n["note_text"], n["created_by"]) for n in notes] == [
        ("lead", "Lead notes:\nCalled from +1 (210) 555-0177", "capturer"),
    ]
    contact = _rows(db, "chisme_contacts", id=delta["id"])[0]
    assert contact["chisme_summary"] == "Summary from lead"
    assert contact["last_contact_date"] == TODAY


def test_try_link_lead_leaves_ambiguous_phone_unlinked(chismebot, db, factories):
    factories.chisme_contact("Chisme Probe Delta", phone="2105550177")
    factories.chisme_contact("Chisme Probe Delta Twin", phone="2105550177")
    lead = factories.chisme_lead(raw_notes="Called from +1 (210) 555-0177", status="unprocessed")

    result = chismebot.try_link_lead_to_existing_contact(lead)

    assert result == lead
    assert _rows(db, "chisme_leads", id=lead["id"])[0]["contact_id"] is None


def test_promote_lead_to_opportunity_creates_once_and_syncs_callback(chismebot, db, factories):
    echo = factories.chisme_contact("Chisme Probe Echo")
    lead = factories.chisme_lead(raw_notes="Kitchen remodel", status="unprocessed",
                 contact_id=echo["id"], callback_date="2031-03-03")

    opp = chismebot.promote_lead_to_opportunity(lead, "Kitchen")

    assert opp["opportunity_name"] == "Chisme Probe Echo — Kitchen"
    assert opp["status"] == "open"
    assert opp["pipeline_stage"] == "New Opportunity"
    assert opp["temperature"] == 50
    assert _rows(db, "chisme_leads", id=lead["id"])[0]["status"] == "processed"
    contact = _rows(db, "chisme_contacts", id=echo["id"])[0]
    assert contact["next_followup_date"] == "2031-03-03"
    assert contact["next_contact_date"] == "2031-03-03"

    again = chismebot.promote_lead_to_opportunity(chismebot.get_lead_by_id(lead["id"]), "Kitchen")

    assert again["id"] == opp["id"]
    assert len(_rows(db, "chisme_opportunities", lead_id=lead["id"])) == 1


def test_insert_contact_note_leaves_contact_untouched(chismebot, db, factories):
    contact = factories.chisme_contact(
        "Chisme Probe Followup", chisme_summary="Repeat client", updated_at="2030-12-01T09:00:00",
    )

    note = chismebot.insert_contact_note(contact["id"], "Second chair", created_by="tester", note_type="crudo_followup")

    journal = _rows(db, "chisme_journals", contact_id=contact["id"])[0]
    assert note["journal_id"] == journal["id"]
    assert note["note_type"] == "crudo_followup"
    assert note["note_text"] == "Second chair"
    assert note["note_date"] == TODAY
    assert note["created_by"] == "tester"
    row = _rows(db, "chisme_contacts", id=contact["id"])[0]
    assert row["chisme_summary"] == "Repeat client"
    assert row["last_contact_date"] == contact["last_contact_date"]
    assert row["updated_at"] == contact["updated_at"]
