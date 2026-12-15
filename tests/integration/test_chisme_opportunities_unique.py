# ABOUTME: Pins one chisme_opportunities row per lead: the unique constraint, the migration's dedupe and the promote's insert fallback.
# ABOUTME: Runs against the local stack; the dedupe test rolls back its own schema change.
from pathlib import Path

import pytest
from postgrest.exceptions import APIError

pytestmark = pytest.mark.integration

MIGRATIONS = Path(__file__).resolve().parents[2] / "supabase" / "migrations"


@pytest.fixture
def chismebot(bot_modules, monkeypatch):
    module = bot_modules["chismebot"]
    monkeypatch.setattr(module, "now_iso", lambda: "2031-01-15T10:00:00")
    return module


def _opportunities(db, lead_id):
    return db.table("chisme_opportunities").select("*").eq("lead_id", lead_id).execute().data


def _migration_sql():
    matches = sorted(MIGRATIONS.glob("*_chisme_opportunities_unique_lead.sql"))
    assert len(matches) == 1, matches
    return matches[0].read_text()


def test_second_opportunity_for_a_lead_is_rejected(db, factories):
    lead = factories.chisme_lead(raw_notes="unique probe", status="unprocessed")
    db.table("chisme_opportunities").insert({"lead_id": lead["id"], "opportunity_name": "first"}).execute()

    with pytest.raises(APIError) as excinfo:
        db.table("chisme_opportunities").insert({"lead_id": lead["id"], "opportunity_name": "second"}).execute()

    assert excinfo.value.code == "23505"
    assert len(_opportunities(db, lead["id"])) == 1


def test_migration_collapses_existing_duplicates_keeping_oldest(pg_conn, factories):
    migration = _migration_sql()
    twice = factories.chisme_lead(raw_notes="twice probe", status="processed")
    once = factories.chisme_lead(raw_notes="once probe", status="processed")
    project = factories.crudo_project("Opportunity Dedupe Probe")

    with pg_conn.transaction(force_rollback=True):
        pg_conn.execute("alter table public.chisme_opportunities drop constraint chisme_opportunities_lead_id_key")
        pg_conn.execute("create index idx_chisme_opportunities_lead on public.chisme_opportunities (lead_id)")
        rows = pg_conn.execute(
            "insert into public.chisme_opportunities (lead_id, opportunity_name, created_at) values "
            "(%s, 'old', '2031-01-01T10:00:00+00:00'), "
            "(%s, 'new', '2031-01-02T10:00:00+00:00'), "
            "(%s, 'only', '2031-01-01T10:00:00+00:00') "
            "returning opportunity_name, id::text",
            (twice["id"], twice["id"], once["id"]),
        ).fetchall()
        ids = dict(rows)
        # A Crudo project that points at the duplicate must follow the kept row, not lose its link.
        pg_conn.execute(
            "update public.crudo_projects set opportunity_id = %s where id = %s",
            (ids["new"], project["id"]),
        )

        pg_conn.execute(migration)

        kept = pg_conn.execute(
            "select lead_id::text, opportunity_name from public.chisme_opportunities "
            "where lead_id in (%s, %s) order by opportunity_name",
            (twice["id"], once["id"]),
        ).fetchall()
        linked = pg_conn.execute(
            "select opportunity_id::text from public.crudo_projects where id = %s", (project["id"],)
        ).fetchone()
        constraint = pg_conn.execute(
            "select 1 from pg_constraint where conname = 'chisme_opportunities_lead_id_key'"
        ).fetchone()
        old_index = pg_conn.execute(
            "select to_regclass('public.idx_chisme_opportunities_lead')"
        ).fetchone()

    assert kept == [(twice["id"], "old"), (once["id"], "only")]
    assert linked == (ids["old"],)
    assert constraint is not None
    assert old_index == (None,)


def test_promote_updates_the_opportunity_another_writer_inserted_first(chismebot, db, factories, monkeypatch):
    # Another bot process inserts between the promote's lookup and its insert.
    card = factories.chisme_contact("Chisme Probe Oscar")
    lead = factories.chisme_lead(raw_notes="race probe", status="unprocessed", contact_id=card["id"])
    [other] = db.table("chisme_opportunities").insert({
        "lead_id": lead["id"], "contact_id": card["id"], "opportunity_name": "other writer",
    }).execute().data
    real_rows = chismebot.response_rows
    hidden = []

    def miss_the_other_writer_once(response):
        rows = real_rows(response)
        if not hidden and rows and rows[0].get("opportunity_name") == "other writer":
            hidden.append(rows[0])
            return []
        return rows

    monkeypatch.setattr(chismebot, "response_rows", miss_the_other_writer_once)

    opp = chismebot.promote_lead_to_opportunity(chismebot.get_lead_by_id(lead["id"]), "Callback")

    [row] = _opportunities(db, lead["id"])
    assert opp is not None and opp["id"] == other["id"] == row["id"]
    assert row["opportunity_name"] == "other writer"
    assert row["scope_notes"] == "race probe"
    assert db.table("chisme_leads").select("status").eq("id", lead["id"]).execute().data[0]["status"] == "processed"


def test_promoting_again_updates_by_lead_and_returns_the_fresh_row(chismebot, db, factories):
    card = factories.chisme_contact("Chisme Probe Papa")
    lead = factories.chisme_lead(raw_notes="first notes", status="unprocessed", contact_id=card["id"])
    first = chismebot.promote_lead_to_opportunity(chismebot.get_lead_by_id(lead["id"]), "Callback")
    db.table("chisme_leads").update({"raw_notes": "second notes"}).eq("id", lead["id"]).execute()

    second = chismebot.promote_lead_to_opportunity(chismebot.get_lead_by_id(lead["id"]), "Callback")

    [row] = _opportunities(db, lead["id"])
    assert first is not None and second is not None
    assert second["id"] == first["id"] == row["id"]
    assert second["scope_notes"] == row["scope_notes"] == "second notes"
