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
