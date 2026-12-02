# ABOUTME: A failing step inside an on_message session listener replies with a ref and keeps the session intact.
# ABOUTME: One test per listener; the failure is injected by making the helper the step calls raise.
import copy
import re

import pytest

from .fakes import FakeChannel, FakeMessage, FakeUser, FakeGuild, get_listener

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

AUTHOR_ID = 900000000000000021
CHANNEL_ID = 910000000000000021


def _message(content):
    return FakeMessage(content, FakeUser(AUTHOR_ID), FakeChannel(CHANNEL_ID), FakeGuild())


async def test_chisme_step_failure_replies_and_keeps_session(
    chisme_bot, bot_modules, factories, monkeypatch, capsys
):
    chisme = bot_modules["chismebot"]
    lead = factories.chisme_lead(raw_notes="Fake lead 21", status="unprocessed")
    chisme.lead_processing_sessions[AUTHOR_ID] = {"step": "add_lead_note", "lead_id": lead["id"], "leads": []}
    before = copy.deepcopy(chisme.lead_processing_sessions[AUTHOR_ID])
    listener = get_listener(chisme_bot, "handle_cremove_session")

    def boom(*args, **kwargs):
        raise RuntimeError("db down")

    real_append = chisme.append_lead_note
    monkeypatch.setattr(chisme, "append_lead_note", boom)
    failing = _message("call back tomorrow")
    await listener(failing)

    sent = failing.channel.sent
    assert len(sent) == 1
    found = re.search(r"Ref `([0-9a-f]{6})`", sent[0])
    assert found
    ref = found.group(1)
    assert "cancel" in sent[0]
    assert "db down" not in sent[0]
    assert f"[LISTENER ERROR ref={ref}]" in capsys.readouterr().err
    assert chisme.lead_processing_sessions[AUTHOR_ID] == before

    monkeypatch.setattr(chisme, "append_lead_note", real_append)
    retry = _message("call back tomorrow")
    await listener(retry)

    assert "Note added" in "\n".join(retry.channel.sent)
    assert chisme.lead_processing_sessions[AUTHOR_ID]["step"] == "lead_menu"
    chisme.lead_processing_sessions.pop(AUTHOR_ID, None)


async def test_receipt_save_failure_replies_with_ref_and_keeps_session(
    crudo_bot, bot_modules, make_ctx, factories, db, monkeypatch, capsys
):
    from .test_crudobot_receipts import _parse_receipt, _reply, _transactions

    crudo = bot_modules["crudobot"]
    ctx = await _parse_receipt(crudo_bot, bot_modules, make_ctx, factories, monkeypatch)
    before = copy.deepcopy(crudo.receipt_parse_sessions[ctx.author.id])
    listener = get_listener(crudo_bot, "handle_crudobot_receipt_confirmation")

    def boom(*args, **kwargs):
        raise RuntimeError("boom")

    real_save = crudo.save_crudo_receipt
    monkeypatch.setattr(crudo, "save_crudo_receipt", boom)
    already_sent = len(ctx.channel.sent)
    failing = _reply(ctx, "save", ctx.channel)
    await listener(failing)

    sent = ctx.channel.sent[already_sent:]
    assert len(sent) == 1
    found = re.search(r"Ref `([0-9a-f]{6})`", sent[0])
    assert found
    assert "SAVE" in sent[0] and "CANCEL" in sent[0]
    assert "boom" not in sent[0] and "RuntimeError" not in sent[0]
    assert f"[LISTENER ERROR ref={found.group(1)}]" in capsys.readouterr().err
    assert crudo.receipt_parse_sessions[ctx.author.id] == before
    assert _transactions(db) == []

    monkeypatch.setattr(crudo, "save_crudo_receipt", real_save)
    await listener(_reply(ctx, "save", ctx.channel))

    assert len(_transactions(db)) == 1
    assert ctx.author.id not in crudo.receipt_parse_sessions


async def test_mdice_save_failure_keeps_prompt_pending(
    metiche_bot, bot_modules, make_ctx, db, monkeypatch, capsys
):
    metiche = bot_modules["metichebot"]
    ctx = make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)
    await metiche_bot.get_command("mdice").callback(ctx, "Daniel", statement="too tired")
    listener = get_listener(metiche_bot, "metiche_time_listener")
    pending = listener.__closure__[listener.__code__.co_freevars.index("mdice_waiting")].cell_contents
    before = copy.deepcopy(pending[AUTHOR_ID])

    def boom(*args, **kwargs):
        raise RuntimeError("db down")

    real_save = metiche.save_mdice_entry
    monkeypatch.setattr(metiche, "save_mdice_entry", boom)
    failing = _message("long week")
    await listener(failing)

    sent = failing.channel.sent
    assert len(sent) == 1
    found = re.search(r"Ref `([0-9a-f]{6})`", sent[0])
    assert found
    assert "db down" not in sent[0]
    assert f"[LISTENER ERROR ref={found.group(1)}]" in capsys.readouterr().err
    assert pending[AUTHOR_ID] == before

    monkeypatch.setattr(metiche, "save_mdice_entry", real_save)
    retry = _message("long week")
    await listener(retry)

    assert "Logged reprogramming entry" in "\n".join(retry.channel.sent)
    assert AUTHOR_ID not in pending
    rows = db.table("metiche_reprogramming_logs").select("reason").eq("reason", "long week").execute().data
    assert len(rows) == 1


async def test_active_day_add_failure_restores_session(
    metiche_bot, bot_modules, make_ctx, db, monkeypatch, capsys
):
    metiche = bot_modules["metichebot"]
    session = metiche.TimeSession(
        channel_id=CHANNEL_ID,
        person="Heaven",
        date_iso="2031-01-15",
        date_label="Jan 15",
        last_timestamp="2031-01-15T10:00:00-06:00",
        setup_complete=True,
    )
    metiche.active_time_sessions[CHANNEL_ID] = session
    monkeypatch.setattr(metiche, "metiche_instance", type("StubMetiche", (), {"push_task_summary_json": lambda self, payload: None})())

    async def get_context(message):
        return make_ctx(author_id=AUTHOR_ID, channel_id=CHANNEL_ID)

    monkeypatch.setattr(metiche_bot, "get_context", get_context)
    listener = get_listener(metiche_bot, "metiche_time_listener")

    def boom(*args, **kwargs):
        raise RuntimeError("db down")

    real_replace = metiche.replace_daily_tasks
    monkeypatch.setattr(metiche, "replace_daily_tasks", boom)
    failing = _message("add call inspector")
    await listener(failing)

    assert session.daily_tasks == []
    assert len(failing.channel.sent) == 1
    found = re.search(r"Ref `([0-9a-f]{6})`", failing.channel.sent[0])
    assert found
    assert "db down" not in failing.channel.sent[0]
    assert f"[LISTENER ERROR ref={found.group(1)}]" in capsys.readouterr().err

    monkeypatch.setattr(metiche, "replace_daily_tasks", real_replace)
    await listener(_message("add call inspector"))

    assert [t["text"] for t in session.daily_tasks] == ["call inspector"]
    rows = db.table("daily_tasks").select("task").eq("calendar_key", "heaven").eq("date", "2031-01-15").execute().data
    assert [r["task"] for r in rows] == ["call inspector"]
    metiche.active_time_sessions.pop(CHANNEL_ID, None)
