# ABOUTME: Pins what the dashboards' publishable (anon) key can do with crudo_labor_entries (bug #194).
# ABOUTME: mobile/jobcost.html reads these rows as anon; the bots write them with the service-role key.
from contextlib import contextmanager

import psycopg
import pytest

pytestmark = pytest.mark.integration

TABLE = "public.crudo_labor_entries"


@contextmanager
def as_role(pg_conn, role):
    """Run statements as `role` inside a transaction that is always rolled back."""
    with pg_conn.transaction(force_rollback=True):
        pg_conn.execute(f"set local role {role}")
        yield pg_conn


def _labor_entry(db, project, worker="Probe Worker", minutes=45):
    return db.table("crudo_labor_entries").insert({
        "project_id": project["id"], "worker": worker, "actual_minutes": minutes,
        "source": "metiche", "notes": "Labor probe",
    }).execute().data[0]


def test_anon_reads_a_projects_labor_entries_like_jobcost_does(pg_conn, db, factories):
    project = factories.crudo_project("Labor Read Probe")
    other = factories.crudo_project("Labor Other Probe")
    entry = _labor_entry(db, project)
    _labor_entry(db, other, worker="Other Worker")

    with as_role(pg_conn, "anon") as conn:
        rows = conn.execute(
            f"select id, worker, actual_minutes from {TABLE} where project_id = %s "
            "order by created_at",
            (project["id"],),
        ).fetchall()

    assert [(str(r[0]), r[1], r[2]) for r in rows] == [(entry["id"], "Probe Worker", 45)]


def test_anon_cannot_insert_labor_entries(pg_conn, factories):
    project = factories.crudo_project("Labor Insert Probe")

    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        with as_role(pg_conn, "anon") as conn:
            conn.execute(
                f"insert into {TABLE} (project_id, worker, actual_minutes) values (%s, 'X', 1)",
                (project["id"],),
            )


@pytest.mark.parametrize(
    "statement",
    [
        f"update {TABLE} set actual_minutes = 0 returning id",
        f"delete from {TABLE} returning id",
    ],
    ids=["update", "delete"],
)
def test_anon_cannot_change_labor_entries(pg_conn, db, factories, statement):
    project = factories.crudo_project("Labor Write Probe")
    _labor_entry(db, project)

    with as_role(pg_conn, "anon") as conn:
        rows = conn.execute(statement).fetchall()

    assert rows == []
