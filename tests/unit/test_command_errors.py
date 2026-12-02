# ABOUTME: Unit tests for bots/errors.py: voice table, ref codes, failure and listener replies, logging.
# ABOUTME: bots.errors has no import side effects, so it is imported directly (never cholobots.py).
import importlib
import re

import pytest

BOT_MODULES = ["metichebot", "chismebot", "guardabot", "crudobot", "obijuan", "vueltabot"]
LISTENER_FLOWS = ["chisme", "metiche_time", "metiche_time_saved", "metiche_mdice", "crudo_receipt"]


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
        text = errors.listener_failure_reply(flow, "abcdef")
        assert "`cancel`" not in text.lower()
        assert "SAVE" not in text and "CANCEL" not in text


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

    async def send(self, text, **kwargs):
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


def _command(callback, name):
    from discord.ext import commands

    callback.__module__ = "bots.obijuan"
    return commands.Command(callback, name=name)


def test_usage_line_from_signature():
    async def callback(ctx, a: str, b: str = ""):
        pass

    line = _errors().usage_line(_command(callback, "demo"))
    assert "`!demo <a> [b]`" in line


def test_usage_line_without_parameters_has_no_trailing_space():
    async def callback(ctx):
        pass

    assert _errors().usage_line(_command(callback, "demo")) == "`!demo`"


def test_usage_line_uses_override_and_example():
    async def callback(ctx, quest_id: str, accepted_price: float):
        pass

    line = _errors().usage_line(_command(callback, "accept"))
    assert "`!accept <quest> <price>`" in line
    assert "`!accept 12 450`" in line


def test_usage_reply_has_usage_line_and_no_ref():
    async def callback(ctx, person: str, *, statement: str):
        pass

    errors = _errors()
    text = errors.usage_reply("metichebot", _command(callback, "mdice"))
    assert "!mdice" in text and "<person>" in text
    assert "ref" not in text.lower()


def test_bad_argument_reply_names_parameter_label():
    async def callback(ctx, quest_id: str, accepted_price: float):
        pass

    errors = _errors()
    command = _command(callback, "accept")
    text = errors.bad_argument_reply("obijuan", command, command.clean_params["accepted_price"])
    assert "price" in text and "number" in text
    assert "!accept <quest> <price>" in text
    assert "accepted_price" not in text


def test_bad_argument_reply_without_parameter_still_gives_usage():
    async def callback(ctx, quest_id: str):
        pass

    text = _errors().bad_argument_reply("obijuan", _command(callback, "questinfo"), None)
    assert "!questinfo <quest>" in text


def command_names_in_source():
    """Every command name and alias declared with a command decorator in the bots and cholobots.py."""
    import ast
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    names = set()
    for path in [root / "cholobots.py", *sorted((root / "bots").glob("*.py"))]:
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for deco in node.decorator_list:
                if not (isinstance(deco, ast.Call) and isinstance(deco.func, ast.Attribute) and deco.func.attr in {"command", "group"}):
                    continue
                declared = node.name
                for kw in deco.keywords:
                    if kw.arg == "name" and isinstance(kw.value, ast.Constant):
                        declared = kw.value.value
                    if kw.arg == "aliases" and isinstance(kw.value, (ast.List, ast.Tuple)):
                        names.update(e.value for e in kw.value.elts if isinstance(e, ast.Constant))
                names.add(declared)
    return names


def test_usage_overrides_name_real_commands():
    overrides = _errors().USAGE_OVERRIDES
    assert overrides
    assert set(overrides) <= command_names_in_source()


@pytest.mark.parametrize(
    "name",
    [
        "mdice", "mping", "oclockin", "questcreate", "accept", "questinfo", "setquest", "sitevisit",
        "note", "update", "materials", "oestimate", "payout", "ownertime", "labor", "questdone", "paid",
    ],
)
def test_internal_name_commands_have_an_override_with_example(name):
    usage, example = _errors().USAGE_OVERRIDES[name]
    assert usage and example.startswith(f"!{name} ")


@pytest.mark.parametrize(
    "typed, expected",
    [("mtody", "mtoday"), ("Mtoday", "mtoday"), ("crudoclse", "crudoclose"), ("gadd", "gadd"), ("chsme", "chisme")],
)
def test_suggest_command_finds_close_typo(typed, expected):
    names = command_names_in_source()
    assert expected in names
    assert _errors().suggest_command(typed, names) == expected


def test_suggest_command_none_for_unrelated():
    assert _errors().suggest_command("blah", command_names_in_source()) is None


def test_no_real_command_suggests_a_different_real_command():
    names = command_names_in_source()
    for name in names:
        assert _errors().suggest_command(name, names) == name


def _fake_commands(**owners):
    from discord.ext import commands

    found = {}
    for name, module in owners.items():
        async def callback(ctx):
            pass

        callback.__module__ = f"bots.{module}"
        found[name] = commands.Command(callback, name=name)
    return found


@pytest.mark.parametrize("typed", ["stop", "Stop", "CANCEL", "cancel"])
def test_not_found_silent_for_listener_words(typed):
    assert _errors().not_found_reply(typed, _fake_commands(mtoday="metichebot")) is None


@pytest.mark.parametrize("typed", ["!", "100", "?!", ""])
def test_not_found_silent_without_letters(typed):
    assert _errors().not_found_reply(typed, _fake_commands(mtoday="metichebot")) is None


def test_suggestion_uses_voice_of_suggested_bot():
    errors = _errors()
    text = errors.not_found_reply("mtody", _fake_commands(mtoday="metichebot", lead="chismebot"))
    assert "`!mtody`" in text
    assert "`!mtoday`" in text
    assert text.startswith(errors.VOICES["metichebot"].name)
    text = errors.not_found_reply("leed", _fake_commands(mtoday="metichebot", lead="chismebot"))
    assert text.startswith(errors.VOICES["chismebot"].name)


def test_no_match_points_to_cholobots_help():
    errors = _errors()
    text = errors.not_found_reply("blah", _fake_commands(mtoday="metichebot"))
    assert text.startswith(errors.VOICES["cholobots"].name)
    assert "`!blah`" in text
    assert "`!cholobots`" in text


def test_not_found_reply_clips_long_names():
    text = _errors().not_found_reply("x" * 5000, _fake_commands(mtoday="metichebot"))
    assert len(text) < 2000


class _FakeCtx:
    def __init__(self, command=None, invoked_with="", all_commands=None, current_parameter=None, fail_send=False):
        self.author = "Daniel"
        self.channel = "leads"
        self.command = command
        self.invoked_with = invoked_with
        self.cog = None
        self.current_parameter = current_parameter
        self.bot = type("FakeBot", (), {"all_commands": all_commands or {}})()
        self._sink = _Sink(fail=fail_send)
        self.sent = self._sink.sent

    async def send(self, text, **kwargs):
        await self._sink.send(text)


def _person_command():
    async def mdice(ctx, person: str, *, reason: str):
        pass

    mdice.__module__ = "bots.metichebot"
    from discord.ext import commands

    return commands.Command(mdice, name="mdice")


def _amount_command():
    async def accept(ctx, quest_id: str, accepted_price: float):
        pass

    accept.__module__ = "bots.obijuan"
    from discord.ext import commands

    return commands.Command(accept, name="accept")


@pytest.mark.asyncio
async def test_invoke_error_sends_one_failure_reply_and_logs_same_ref(capsys):
    from discord.ext import commands

    cmd = _person_command()
    ctx = _FakeCtx(command=cmd)
    boom = commands.CommandInvokeError(RuntimeError("secret supabase detail"))
    await _errors().handle_command_error(ctx, boom)
    assert len(ctx.sent) == 1
    found = re.search(r"ref `([0-9a-f]{6})`", ctx.sent[0])
    assert found is not None
    ref = found.group(1)
    err = capsys.readouterr().err
    assert f"[COMMAND ERROR ref={ref}] !mdice" in err
    assert "RuntimeError: secret supabase detail" in err
    assert "secret supabase detail" not in ctx.sent[0]
    assert _errors().VOICES["metichebot"].failure_opener in ctx.sent[0]


@pytest.mark.asyncio
async def test_missing_argument_sends_usage_without_ref_or_traceback(capsys):
    from discord.ext import commands

    cmd = _person_command()
    ctx = _FakeCtx(command=cmd)
    await _errors().handle_command_error(ctx, commands.MissingRequiredArgument(cmd.clean_params["person"]))
    assert len(ctx.sent) == 1
    assert "!mdice <person> <what they said>" in ctx.sent[0]
    assert "ref" not in ctx.sent[0].lower()
    err = capsys.readouterr().err
    assert "[COMMAND USAGE] !mdice" in err
    assert "Traceback" not in err


@pytest.mark.asyncio
async def test_bad_argument_names_parameter(capsys):
    from discord.ext import commands

    cmd = _amount_command()
    ctx = _FakeCtx(command=cmd, current_parameter=cmd.clean_params["accepted_price"])
    await _errors().handle_command_error(ctx, commands.BadArgument("nope"))
    assert len(ctx.sent) == 1
    assert "price" in ctx.sent[0]
    assert "!accept <quest> <price>" in ctx.sent[0]
    assert "Traceback" not in capsys.readouterr().err


@pytest.mark.asyncio
async def test_other_user_input_errors_get_usage(capsys):
    from discord.ext import commands

    ctx = _FakeCtx(command=_person_command())
    await _errors().handle_command_error(ctx, commands.UnexpectedQuoteError('"'))
    assert len(ctx.sent) == 1
    assert "!mdice" in ctx.sent[0]
    assert "ref `" not in ctx.sent[0]
    assert "[COMMAND USAGE] !mdice" in capsys.readouterr().err


@pytest.mark.asyncio
async def test_command_not_found_suggests(capsys):
    from discord.ext import commands

    ctx = _FakeCtx(invoked_with="mtody", all_commands=_fake_commands(mtoday="metichebot"))
    await _errors().handle_command_error(ctx, commands.CommandNotFound('Command "mtody" is not found'))
    assert len(ctx.sent) == 1
    assert "!mtoday" in ctx.sent[0]
    assert "[COMMAND ERROR" not in capsys.readouterr().err


@pytest.mark.asyncio
async def test_command_not_found_for_listener_word_sends_nothing():
    from discord.ext import commands

    ctx = _FakeCtx(invoked_with="Stop", all_commands=_fake_commands(mtoday="metichebot"))
    await _errors().handle_command_error(ctx, commands.CommandNotFound("x"))
    assert ctx.sent == []


@pytest.mark.asyncio
async def test_command_with_own_error_handler_sends_nothing(capsys):
    from discord.ext import commands

    cmd = _person_command()

    @cmd.error
    async def own_handler(ctx, error):
        pass

    ctx = _FakeCtx(command=cmd)
    await _errors().handle_command_error(ctx, commands.CommandInvokeError(RuntimeError("x")))
    assert ctx.sent == []
    assert capsys.readouterr().err == ""


@pytest.mark.asyncio
async def test_send_failure_is_logged_not_raised(capsys):
    from discord.ext import commands

    ctx = _FakeCtx(command=_person_command(), fail_send=True)
    await _errors().handle_command_error(ctx, commands.CommandInvokeError(RuntimeError("x")))
    err = capsys.readouterr().err
    assert "[ERROR REPLY FAILED" in err


@pytest.mark.asyncio
async def test_handler_never_raises_on_unexpected_context(capsys):
    from discord.ext import commands

    class Broken:
        @property
        def command(self):
            raise AttributeError("ctx exploded")

    await _errors().handle_command_error(Broken(), commands.CommandInvokeError(RuntimeError("x")))
    assert "[HANDLER ERROR" in capsys.readouterr().err


def test_not_found_reply_cannot_close_the_inline_code_span():
    text = _errors().not_found_reply("x`@everyone", _fake_commands(mtoday="metichebot"))
    assert "`!x'@everyone`" in text


def test_failure_reply_cannot_close_the_inline_code_span():
    assert "`!x'@everyone`" in _errors().failure_reply("metichebot", "x`@everyone", "abcdef")


@pytest.mark.asyncio
async def test_safe_send_disables_mentions():
    class _KwSink:
        def __init__(self):
            self.kwargs: dict = {}

        async def send(self, text, **kwargs):
            self.kwargs = kwargs

    sink = _KwSink()
    await _errors().safe_send(sink, "hola", None)
    assert sink.kwargs["allowed_mentions"].everyone is False


def test_receipt_failure_reply_warns_of_a_partial_save():
    text = _errors().listener_failure_reply("crudo_receipt", "abcdef")
    assert "may already be saved" in text and "Check" in text


def test_is_delivery_error_only_for_discord_failures():
    import discord

    errors = _errors()
    assert errors.is_delivery_error(discord.DiscordException("send failed"))
    assert not errors.is_delivery_error(RuntimeError("supabase down"))


def test_mark_persisted_makes_exception_a_no_rewind_error():
    errors = _errors()
    plain = RuntimeError("db down")
    assert not errors.is_delivery_error(plain)
    assert errors.is_delivery_error(errors.mark_persisted(plain))


def test_saved_time_block_reply_tells_user_not_to_resend():
    text = _errors().listener_failure_reply("metiche_time_saved", "abcdef")
    assert "saved" in text and "twice" in text and "abcdef" in text


def test_bang_nevermind_is_not_a_listener_word():
    # Chismebot's listener returns on any `!` message that is not !cancel/!stop, so !nevermind gets one reply only.
    assert _errors().not_found_reply("nevermind", {}) is not None
