# ABOUTME: Unit tests for bots/errors.py: voice table, ref codes, failure and listener replies, logging.
# ABOUTME: bots.errors has no import side effects, so it is imported directly (never cholobots.py).
import importlib
import re

import pytest

BOT_MODULES = ["metichebot", "chismebot", "guardabot", "crudobot", "obijuan", "vueltabot"]
LISTENER_FLOWS = ["chisme", "metiche_time", "metiche_mdice", "crudo_receipt"]


def _errors():
    return importlib.import_module("bots.errors")


@pytest.mark.parametrize("name", BOT_MODULES)
def test_owner_for_module_maps_each_bot_module(name):
    assert _errors().owner_for_module(f"bots.{name}") == name


@pytest.mark.parametrize("module", ["__main__", None, "somewhere.else"])
def test_owner_for_module_defaults_to_cholobots(module):
    assert _errors().owner_for_module(module) == "cholobots"


def test_owner_of_uses_callback_module():
    from discord.ext import commands

    async def callback(ctx):
        pass

    callback.__module__ = "bots.guardabot"
    assert _errors().owner_of(commands.Command(callback, name="gadd")) == "guardabot"
    assert _errors().owner_of(None) == "cholobots"


def test_every_owner_has_a_voice():
    errors = _errors()
    for key in [*BOT_MODULES, "cholobots"]:
        voice = errors.VOICES[key]
        assert voice.failure_opener
        assert "{cmd}" in voice.usage_opener or key == "cholobots"


def test_new_ref_is_six_lowercase_hex():
    errors = _errors()
    refs = {errors.new_ref() for _ in range(20)}
    assert all(re.fullmatch(r"[0-9a-f]{6}", r) for r in refs)
    assert len(refs) > 1


@pytest.mark.parametrize("owner", [*BOT_MODULES, "cholobots"])
def test_failure_reply_carries_command_safety_line_and_ref(owner):
    errors = _errors()
    text = errors.failure_reply(owner, "cshow", "c7f2a1")
    assert "!cshow" in text
    assert errors.SAFETY_LINE in text
    assert "c7f2a1" in text
    assert errors.VOICES[owner].failure_opener in text


def test_failure_reply_never_contains_exception_text():
    errors = _errors()
    text = errors.failure_reply("crudobot", "crudoclose", "abcdef")
    assert "Traceback" not in text
    assert "Error" not in text


def test_every_reply_is_under_2000_chars():
    errors = _errors()
    long_name = "x" * 5000
    assert len(errors.failure_reply("chismebot", long_name, "abcdef")) < 2000
    for flow in LISTENER_FLOWS:
        assert len(errors.listener_failure_reply(flow, "abcdef", noun="y" * 5000)) < 2000


@pytest.mark.parametrize("flow", LISTENER_FLOWS)
def test_listener_failure_reply_carries_ref_for_each_flow(flow):
    text = _errors().listener_failure_reply(flow, "09be44", noun="lead")
    assert "09be44" in text


def test_listener_failure_reply_names_only_its_own_keywords():
    errors = _errors()
    assert "CANCEL" in errors.listener_failure_reply("crudo_receipt", "abcdef")
    assert "SAVE" in errors.listener_failure_reply("crudo_receipt", "abcdef")
    assert "cancel" in errors.listener_failure_reply("chisme", "abcdef", noun="lead")
    assert "lead" in errors.listener_failure_reply("chisme", "abcdef", noun="lead")
    for flow in ("metiche_time", "metiche_mdice"):
        lowered = errors.listener_failure_reply(flow, "abcdef").lower()
        assert "cancel" not in lowered
        assert "save" not in lowered.replace("didn't save", "")


def test_listener_failure_reply_rejects_unknown_flow():
    with pytest.raises(KeyError):
        _errors().listener_failure_reply("nope", "abcdef")


def test_log_failure_prints_ref_command_user_channel_and_traceback(capsys):
    errors = _errors()
    try:
        raise RuntimeError("db down")
    except RuntimeError as exc:
        errors.log_failure("c7f2a1", "!cshow", "Heaven", 42, "general", exc)
    err = capsys.readouterr().err
    assert "[COMMAND ERROR ref=c7f2a1]" in err
    assert "!cshow" in err and "Heaven" in err and "(42)" in err and "#general" in err
    assert "Traceback" in err and "RuntimeError: db down" in err


def test_log_failure_listener_kind(capsys):
    errors = _errors()
    errors.log_failure("abc123", "chisme session", "Daniel", 7, "leads", ValueError("x"), kind="LISTENER ERROR")
    assert "[LISTENER ERROR ref=abc123]" in capsys.readouterr().err


class _Sink:
    def __init__(self, fail=False):
        self.sent = []
        self.fail = fail

    async def send(self, text):
        if self.fail:
            raise RuntimeError("discord 500")
        self.sent.append(text)


@pytest.mark.asyncio
async def test_safe_send_sends_text():
    sink = _Sink()
    await _errors().safe_send(sink, "hola", "abcdef")
    assert sink.sent == ["hola"]


@pytest.mark.asyncio
async def test_safe_send_logs_and_swallows_send_error(capsys):
    await _errors().safe_send(_Sink(fail=True), "hola", "abcdef")
    err = capsys.readouterr().err
    assert "[ERROR REPLY FAILED ref=abcdef]" in err
    assert "discord 500" in err
