# ABOUTME: Regression tests for bug #16: Crudobot dates material transactions with the business-local (Chicago) day.
# ABOUTME: Patches crudobot.local_today and checks the stored transaction_date for manual entries and undated receipts.
from datetime import date

import pytest

pytestmark = pytest.mark.integration

LOCAL_TODAY = date(2031, 1, 15)


@pytest.fixture
def crudobot(bot_modules, monkeypatch):
    module = bot_modules["crudobot"]
    monkeypatch.setattr(module, "local_today", lambda: LOCAL_TODAY)
    return module


def _stored_date(db, tx_id):
    rows = db.table("crudo_material_transactions").select("transaction_date").eq("id", tx_id).execute().data
    return rows[0]["transaction_date"]


def test_manual_material_uses_local_date(crudobot, factories, db):
    project = factories.crudo_project(name="Test Date Job 16")

    tx, _item = crudobot.save_manual_material(project, "wire nuts", 1, 5.0)

    assert _stored_date(db, tx["id"]) == "2031-01-15"


def test_undated_receipt_uses_local_date(crudobot, factories, db):
    project = factories.crudo_project(name="Test Receipt Date Job 16")
    session = {
        "project": project,
        "customer_name": "Test Receipt Date Job 16 Contact",
        "parsed": {"vendor": "Fake Supply 16", "transaction_type": "purchase", "total": 5.0, "items": []},
        "filename": "r.pdf",
        "sha256": "0" * 64,
    }

    tx, _items = crudobot.save_crudo_receipt(session)

    assert _stored_date(db, tx["id"]) == "2031-01-15"
