# ABOUTME: Pins one chisme_journals row per contact: the unique constraint, the migration's merge and ensure_journal's retry.
# ABOUTME: Runs against the local stack; the merge test rolls back its own schema change.
from pathlib import Path

import pytest
from postgrest.exceptions import APIError

pytestmark = pytest.mark.integration

MIGRATIONS = Path(__file__).resolve().parents[2] / "supabase" / "migrations"


@pytest.fixture
def chismebot(bot_modules):
    return bot_modules["chismebot"]


def _journal_rows(db, contact_id):
    return db.table("chisme_journals").select("*").eq("contact_id", contact_id).execute().data


def _migration_sql():
    matches = sorted(MIGRATIONS.glob("*_chisme_journals_unique_contact.sql"))
    assert len(matches) == 1, matches
    sql = matches[0].read_text()
    # The file opens and commits its own transaction; the test runs it inside one it rolls back.
    assert sql.count("\nbegin;\n") == 1 and sql.rstrip().endswith("\ncommit;"), "migration lost its transaction"
    return sql.replace("\nbegin;\n", "\n", 1).rstrip().removesuffix("commit;")


def test_second_journal_for_a_contact_is_rejected(db, factories):
    contact = factories.chisme_contact("Journal Unique Probe")
    db.table("chisme_journals").insert({"contact_id": contact["id"]}).execute()

    with pytest.raises(APIError) as excinfo:
        db.table("chisme_journals").insert({"contact_id": contact["id"]}).execute()

    assert excinfo.value.code == "23505"
    assert len(_journal_rows(db, contact["id"])) == 1


def test_migration_merges_duplicate_journals_into_the_oldest(pg_conn, factories):
    migration = _migration_sql()
    twice = factories.chisme_contact("Journal Twice Probe")
    once = factories.chisme_contact("Journal Once Probe")

    with pg_conn.transaction(force_rollback=True):
        pg_conn.execute("alter table public.chisme_journals drop constraint chisme_journals_contact_id_key")
        old, new, only = (
            pg_conn.execute(
                "insert into public.chisme_journals (contact_id, created_at, title, entry) "
                "values (%s, %s, %s, %s) returning id::text",
                params,
            ).fetchone()[0]
            for params in (
                (twice["id"], "2031-01-01T10:00:00+00:00", None, None),
                (twice["id"], "2031-01-02T10:00:00+00:00", "Twice title", "Twice entry"),
                (once["id"], "2031-01-01T10:00:00+00:00", "Once title", None),
            )
        )
        pg_conn.execute(
            "insert into public.chisme_notes (journal_id, contact_id, note_text) values "
            "(%s, %s, 'under old'), (%s, %s, 'under new'), (%s, %s, 'under only')",
            (old, twice["id"], new, twice["id"], only, once["id"]),
        )

        pg_conn.execute(migration)

        journals = pg_conn.execute(
            "select id::text, contact_id::text, title, entry from public.chisme_journals "
            "where contact_id in (%s, %s) order by title",
            (twice["id"], once["id"]),
        ).fetchall()
        notes = pg_conn.execute(
            "select note_text, journal_id::text from public.chisme_notes "
            "where contact_id in (%s, %s) order by note_text",
            (twice["id"], once["id"]),
        ).fetchall()
        constraint = pg_conn.execute(
            "select 1 from pg_constraint where conname = 'chisme_journals_contact_id_key'"
        ).fetchone()

    assert journals == [
        (only, once["id"], "Once title", None),
        (old, twice["id"], "Twice title", "Twice entry"),
    ]
    assert notes == [("under new", old), ("under old", old), ("under only", only)]
    assert constraint is not None


def test_ensure_journal_returns_the_journal_another_writer_inserted_first(chismebot, db, factories, monkeypatch):
    # Another bot process inserts between ensure_journal's lookup and its insert.
    contact = factories.chisme_contact("Journal Race Probe")
    [other] = db.table("chisme_journals").insert({"contact_id": contact["id"]}).execute().data
    real_response_rows = chismebot.response_rows
    calls = []

    def miss_first_lookup(response):
        calls.append(response)
        return [] if len(calls) == 1 else real_response_rows(response)

    monkeypatch.setattr(chismebot, "response_rows", miss_first_lookup)

    journal = chismebot.ensure_journal(contact["id"])

    assert journal is not None
    assert journal["id"] == other["id"]
    assert len(_journal_rows(db, contact["id"])) == 1
