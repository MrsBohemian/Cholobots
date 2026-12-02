# ABOUTME: Pins one Oven (chisme_active) row per contact: the unique constraint, the migration's dedupe and set_active's upsert.
# ABOUTME: Runs against the local stack; the dedupe test rolls back its own schema change.
from pathlib import Path

import pytest
from postgrest.exceptions import APIError

pytestmark = pytest.mark.integration

MIGRATIONS = Path(__file__).resolve().parents[2] / "supabase" / "migrations"
NO_ID = "00000000-0000-0000-0000-000000000000"


@pytest.fixture
def chismebot(bot_modules, monkeypatch):
    module = bot_modules["chismebot"]
    monkeypatch.setattr(module, "now_iso", lambda: "2031-01-15T10:00:00")
    return module


def _oven_rows(db, contact_id):
    return db.table("chisme_active").select("*").eq("contact_id", contact_id).execute().data


def _migration_sql():
    matches = sorted(MIGRATIONS.glob("*_chisme_active_unique_contact.sql"))
    assert len(matches) == 1, matches
    return matches[0].read_text()


def test_second_oven_row_for_a_contact_is_rejected(db, factories):
    contact = factories.chisme_contact("Oven Unique Probe")
    db.table("chisme_active").insert({"contact_id": contact["id"]}).execute()

    with pytest.raises(APIError) as excinfo:
        db.table("chisme_active").insert({"contact_id": contact["id"]}).execute()

    assert excinfo.value.code == "23505"
    assert len(_oven_rows(db, contact["id"])) == 1


def test_migration_collapses_existing_duplicates_keeping_newest(pg_conn, factories):
    migration = _migration_sql()
    twice = factories.chisme_contact("Oven Twice Probe")
    once = factories.chisme_contact("Oven Once Probe")

    with pg_conn.transaction(force_rollback=True):
        pg_conn.execute("alter table public.chisme_active drop constraint chisme_active_contact_id_key")
        pg_conn.execute("create index chisme_active_contact_id_idx on public.chisme_active (contact_id)")
        pg_conn.execute(
            "insert into public.chisme_active (contact_id, active_reason, updated_at) values "
            "(%s, 'old', '2031-01-01T10:00:00+00:00'), "
            "(%s, 'new', '2031-01-02T10:00:00+00:00'), "
            "(%s, 'only', '2031-01-01T10:00:00+00:00')",
            (twice["id"], twice["id"], once["id"]),
        )

        pg_conn.execute(migration)

        rows = pg_conn.execute(
            "select contact_id::text, active_reason from public.chisme_active "
            "where contact_id in (%s, %s) order by active_reason",
            (twice["id"], once["id"]),
        ).fetchall()
        constraint = pg_conn.execute(
            "select 1 from pg_constraint where conname = 'chisme_active_contact_id_key'"
        ).fetchone()
        old_index = pg_conn.execute(
            "select to_regclass('public.chisme_active_contact_id_idx')"
        ).fetchone()

    assert rows == [(twice["id"], "new"), (once["id"], "only")]
    assert constraint is not None
    assert old_index == (None,)


def test_set_active_keeps_the_existing_row(chismebot, db, factories):
    db.table("chisme_active").delete().neq("id", NO_ID).execute()
    contact = factories.chisme_contact("Oven Upsert Probe")

    chismebot.set_active(contact, "first", burner_position=2)
    [first] = _oven_rows(db, contact["id"])
    chismebot.set_active(contact, "second", burner_position=3)
    [second] = _oven_rows(db, contact["id"])

    assert second["id"] == first["id"]
    assert second["created_at"] == first["created_at"]
    assert second["active_reason"] == "second"
    assert second["burner_position"] == 3


def test_set_active_updates_the_row_another_writer_inserted_first(chismebot, db, factories, monkeypatch):
    # Another bot process inserts between set_active's lookup and its insert.
    contact = factories.chisme_contact("Oven Race Probe")
    db.table("chisme_active").insert({"contact_id": contact["id"], "active_reason": "other writer"}).execute()
    monkeypatch.setattr(chismebot, "response_rows", lambda response: [])

    chismebot.set_active(contact, "this writer", burner_position=2)

    [row] = _oven_rows(db, contact["id"])
    assert row["active_reason"] == "this writer"
    assert row["burner_position"] == 2
