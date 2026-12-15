# ABOUTME: Regression tests for Crudobot receipt confirmation against the local Supabase stack.
# ABOUTME: Drives !crudoreceipt through its callback, then feeds replies to the confirmation listener.
from datetime import timedelta
from types import SimpleNamespace

import pytest

from .fakes import FakeAttachment, FakeChannel, FakeMessage, get_listener as find_listener

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

AUTHOR_ID = 900000000000000002
CHANNEL_A = 910000000000000002
CHANNEL_B = 910000000000000003
VENDOR = "Fake Hardware Supply 51"
PARSED = {
    "vendor": VENDOR,
    "transaction_type": "purchase",
    "transaction_date": "2031-01-15",
    "receipt_number": None,
    "subtotal": 10.0,
    "tax": 0.83,
    "total": 10.83,
    "notes": None,
    "items": [{
        "sku": None, "description": "wire nuts", "quantity": 1, "unit": "each",
        "unit_price": 10.0, "line_total": 10.0, "category": "electrical",
    }],
}


async def _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch):
    factories.crudo_project(name="Test Receipt Job 51", status="active", tasks_pending=1)
    monkeypatch.setattr(
        bot_modules["crudobot"], "parse_receipt_with_openai",
        lambda filename, content_type, data: dict(PARSED),
    )
    attachment = FakeAttachment("r.pdf", "application/pdf", b"%PDF-1.4 test")
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_A, attachments=[attachment])
    await crudo_bot.get_command("crudoreceipt").callback(ctx, project_query="Test Receipt Job 51")
    assert _session_key(bot_modules) in bot_modules["crudobot"].receipt_parse_sessions
    return ctx


def _session_key(bot_modules):
    return bot_modules["crudobot"].receipt_session_key(CHANNEL_A, AUTHOR_ID)


def _reply(ctx, text, channel):
    return FakeMessage(text, ctx.author, channel, ctx.guild)


def _transactions(db):
    return db.table("crudo_material_transactions").select("*").eq("vendor", VENDOR).execute().data


async def test_receipt_yes_from_other_channel_does_not_save(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch
):
    ctx = await _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch)
    listener = find_listener(crudo_bot, "handle_crudobot_receipt_confirmation")
    other_channel = FakeChannel(CHANNEL_B)

    await listener(_reply(ctx, "yes", other_channel))

    assert _transactions(db) == []
    assert _session_key(bot_modules) in bot_modules["crudobot"].receipt_parse_sessions


async def test_receipt_save_from_other_channel_does_not_save(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch
):
    ctx = await _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch)
    listener = find_listener(crudo_bot, "handle_crudobot_receipt_confirmation")
    other_channel = FakeChannel(CHANNEL_B)

    await listener(_reply(ctx, "save", other_channel))

    assert _transactions(db) == []
    assert other_channel.sent == []
    assert _session_key(bot_modules) in bot_modules["crudobot"].receipt_parse_sessions


async def test_receipt_yes_in_same_channel_does_not_save(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch
):
    ctx = await _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch)
    listener = find_listener(crudo_bot, "handle_crudobot_receipt_confirmation")
    sent_before = len(ctx.channel.sent)

    await listener(_reply(ctx, "yes", ctx.channel))
    await listener(_reply(ctx, "1", ctx.channel))

    assert _transactions(db) == []
    assert len(ctx.channel.sent) == sent_before
    assert _session_key(bot_modules) in bot_modules["crudobot"].receipt_parse_sessions


async def test_receipt_stop_does_not_discard(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch
):
    ctx = await _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch)
    listener = find_listener(crudo_bot, "handle_crudobot_receipt_confirmation")

    await listener(_reply(ctx, "stop", ctx.channel))

    assert _session_key(bot_modules) in bot_modules["crudobot"].receipt_parse_sessions

    await listener(_reply(ctx, "save", ctx.channel))

    assert len(_transactions(db)) == 1


async def test_receipt_cancel_discards(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch
):
    ctx = await _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch)
    listener = find_listener(crudo_bot, "handle_crudobot_receipt_confirmation")

    await listener(_reply(ctx, "cancel", ctx.channel))

    assert _transactions(db) == []
    assert _session_key(bot_modules) not in bot_modules["crudobot"].receipt_parse_sessions
    assert "discarded" in ctx.channel.sent[-1]


async def test_expired_receipt_is_not_saved(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch
):
    ctx = await _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch)
    listener = find_listener(crudo_bot, "handle_crudobot_receipt_confirmation")
    crudobot = bot_modules["crudobot"]
    created_at = crudobot.receipt_parse_sessions[_session_key(bot_modules)]["created_at"]
    monkeypatch.setattr(crudobot, "receipt_now", lambda: created_at + timedelta(minutes=11))

    await listener(_reply(ctx, "save", ctx.channel))

    assert _transactions(db) == []
    assert _session_key(bot_modules) not in crudobot.receipt_parse_sessions
    assert "expired" in ctx.channel.sent[-1]


async def test_expired_receipt_is_swept_by_another_users_message(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch
):
    ctx = await _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch)
    listener = find_listener(crudo_bot, "handle_crudobot_receipt_confirmation")
    crudobot = bot_modules["crudobot"]
    created_at = crudobot.receipt_parse_sessions[_session_key(bot_modules)]["created_at"]
    monkeypatch.setattr(crudobot, "receipt_now", lambda: created_at + timedelta(minutes=11))
    other = SimpleNamespace(id=AUTHOR_ID + 1, bot=False)

    await listener(FakeMessage("hola", other, FakeChannel(CHANNEL_B), ctx.guild))

    assert crudobot.receipt_parse_sessions == {}
    assert _transactions(db) == []


async def test_receipt_save_in_same_channel_saves_transaction_and_items(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch
):
    ctx = await _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch)
    listener = find_listener(crudo_bot, "handle_crudobot_receipt_confirmation")

    await listener(_reply(ctx, "save", ctx.channel))

    transactions = _transactions(db)
    assert len(transactions) == 1
    assert float(transactions[0]["total"]) == 10.83
    items = (
        db.table("crudo_material_transaction_items").select("*")
        .eq("transaction_id", transactions[0]["id"]).execute().data
    )
    assert [i["item_name"] for i in items] == ["wire nuts"]
    assert _session_key(bot_modules) not in bot_modules["crudobot"].receipt_parse_sessions


async def test_unreadable_receipt_offers_no_save(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch
):
    factories.crudo_project(name="Test Receipt Job 51", status="active", tasks_pending=1)
    crudobot = bot_modules["crudobot"]
    unreadable = crudobot.clean_receipt_payload({"vendor": VENDOR, "items": []})
    monkeypatch.setattr(
        crudobot, "parse_receipt_with_openai", lambda filename, content_type, data: dict(unreadable),
    )
    attachment = FakeAttachment("r.pdf", "application/pdf", b"%PDF-1.4 test")
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_A, attachments=[attachment])

    await crudo_bot.get_command("crudoreceipt").callback(ctx, project_query="Test Receipt Job 51")

    assert _session_key(bot_modules) not in crudobot.receipt_parse_sessions
    assert "SAVE" not in ctx.channel.sent[-1]
    assert "clearer" in ctx.channel.sent[-1]

    await find_listener(crudo_bot, "handle_crudobot_receipt_confirmation")(_reply(ctx, "save", ctx.channel))

    assert _transactions(db) == []


async def test_same_file_without_receipt_number_is_caught_as_duplicate(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch
):
    # Bug #374: a receipt with no receipt number was saved again on every scan.
    ctx = await _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch)
    listener = find_listener(crudo_bot, "handle_crudobot_receipt_confirmation")
    await listener(_reply(ctx, "save", ctx.channel))
    assert len(_transactions(db)) == 1

    attachment = FakeAttachment("r-again.pdf", "application/pdf", b"%PDF-1.4 test")
    again = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_A, attachments=[attachment])
    await crudo_bot.get_command("crudoreceipt").callback(again, project_query="Test Receipt Job 51")

    assert _session_key(bot_modules) not in bot_modules["crudobot"].receipt_parse_sessions
    assert "already saved" in again.channel.sent[-1]
    await listener(_reply(again, "save", again.channel))
    assert len(_transactions(db)) == 1


async def test_different_file_without_receipt_number_is_not_a_duplicate(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch
):
    ctx = await _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch)
    listener = find_listener(crudo_bot, "handle_crudobot_receipt_confirmation")
    await listener(_reply(ctx, "save", ctx.channel))

    attachment = FakeAttachment("other.pdf", "application/pdf", b"%PDF-1.4 another receipt")
    again = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_A, attachments=[attachment])
    await crudo_bot.get_command("crudoreceipt").callback(again, project_query="Test Receipt Job 51")

    assert _session_key(bot_modules) in bot_modules["crudobot"].receipt_parse_sessions


async def test_two_previews_of_same_file_save_only_once(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch
):
    ctx = await _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch)
    listener = find_listener(crudo_bot, "handle_crudobot_receipt_confirmation")
    attachment = FakeAttachment("r.pdf", "application/pdf", b"%PDF-1.4 test")
    other = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_B, attachments=[attachment])
    await crudo_bot.get_command("crudoreceipt").callback(other, project_query="Test Receipt Job 51")
    other_key = bot_modules["crudobot"].receipt_session_key(CHANNEL_B, AUTHOR_ID)
    assert other_key in bot_modules["crudobot"].receipt_parse_sessions

    await listener(_reply(ctx, "save", ctx.channel))
    await listener(_reply(other, "save", other.channel))

    assert len(_transactions(db)) == 1
    assert "already saved" in other.channel.sent[-1]
    assert other_key not in bot_modules["crudobot"].receipt_parse_sessions
