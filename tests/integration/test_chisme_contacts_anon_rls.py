# ABOUTME: Pins what the dashboards' publishable (anon) key can write directly on the chisme_contacts table.
# ABOUTME: Runs each statement as the anon role over the local stack's Postgres, the role PostgREST uses for that key.
from contextlib import contextmanager

import psycopg
import pytest

pytestmark = pytest.mark.integration

TABLE = "public.chisme_contacts"
VIEW = "public.chisme_dashboard_contacts"
DASHBOARD_COLUMNS = ["hotlist_temperature", "do_not_pursue"]
OTHER_COLUMNS = ["name", "phone", "lifetime_value"]


@contextmanager
def as_role(pg_conn, role):
    """Run statements as `role` inside a transaction that is always rolled back."""
    with pg_conn.transaction(force_rollback=True):
        pg_conn.execute(f"set local role {role}")
        yield pg_conn


def _can_update_column(pg_conn, role, column):
    return pg_conn.execute(
        "select has_column_privilege(%s, %s, %s, 'UPDATE')", (role, TABLE, column)
    ).fetchone()[0]


@pytest.mark.parametrize("role", ["anon", "authenticated"])
def test_dashboard_roles_hold_only_select_on_contacts_table(pg_conn, role):
    privileges = ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"]
    held = {
        p for p in privileges
        if pg_conn.execute("select has_table_privilege(%s, %s, %s)", (role, TABLE, p)).fetchone()[0]
    }

    assert held == {"SELECT"}


def test_anon_may_update_only_the_dashboard_columns(pg_conn):
    anon = {c: _can_update_column(pg_conn, "anon", c) for c in DASHBOARD_COLUMNS + OTHER_COLUMNS}
    authenticated = {
        c: _can_update_column(pg_conn, "authenticated", c)
        for c in DASHBOARD_COLUMNS + OTHER_COLUMNS
    }

    assert anon == {c: c in DASHBOARD_COLUMNS for c in DASHBOARD_COLUMNS + OTHER_COLUMNS}
    assert not any(authenticated.values())


@pytest.mark.parametrize(
    "statement",
    [
        f"update {TABLE} set phone = '0000000000'",
        f"update {TABLE} set name = 'renamed'",
        f"insert into {TABLE} (name) values ('Injected')",
        f"delete from {TABLE}",
    ],
    ids=["update-phone", "update-name", "insert", "delete"],
)
def test_anon_cannot_rewrite_contact_details_on_the_table(pg_conn, factories, statement):
    factories.chisme_contact("Table Write Probe", hotlist_temperature=50, phone="2105550151")

    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        with as_role(pg_conn, "anon") as conn:
            conn.execute(statement)


def test_anon_cannot_push_temperature_outside_the_hotlist_range(pg_conn, factories):
    contact = factories.chisme_contact("Table Range Probe", hotlist_temperature=50)

    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        with as_role(pg_conn, "anon") as conn:
            conn.execute(
                f"update {TABLE} set hotlist_temperature = 150 where id = %s", (contact["id"],)
            )


@pytest.mark.parametrize(
    "fields",
    [
        {"hotlist_temperature": 30},
        {"hotlist_temperature": 80},
        {"hotlist_temperature": -5, "do_not_pursue": True},
    ],
    ids=["fridge", "stovetop", "parked"],
)
def test_anon_can_save_temperatures_through_the_view_for_every_dashboard_range(
    pg_conn, factories, fields
):
    # Bot-created rows carry no lifetime_value; customers.html saves through the view by id.
    contact = factories.chisme_contact("Table Save Probe", **fields)

    with as_role(pg_conn, "anon") as conn:
        rows = conn.execute(
            f"update {VIEW} set hotlist_temperature = 50, do_not_pursue = false "
            "where id = %s returning id, hotlist_temperature, do_not_pursue",
            (contact["id"],),
        ).fetchall()

    assert [(str(r[0]), r[1], r[2]) for r in rows] == [(contact["id"], 50, False)]


def test_anon_cannot_update_contacts_outside_the_hotlist_range(pg_conn, factories):
    hidden = factories.chisme_contact("Table Hidden Probe", hotlist_temperature=150)

    with as_role(pg_conn, "anon") as conn:
        rows = conn.execute(
            f"update {VIEW} set hotlist_temperature = 50 where id = %s returning id",
            (hidden["id"],),
        ).fetchall()

    assert rows == []
