# ABOUTME: Unit tests for Obi Juan's help menu, the !questcreate hint and quest timestamps (bug #15).
# ABOUTME: Every command the help or hint names must be a registered Obi Juan command, called with its real arguments.
import datetime as dt
import re

import discord
import pytest
from discord.ext import commands


class _FakeCtx:
    def __init__(self):
        self.sent = []

    async def send(self, content=None, **kwargs):
        self.sent.append(content)


def _cog(obijuan):
    bot = commands.Bot(command_prefix="!", intents=discord.Intents.none())
    return obijuan.ObiJuan(bot)


def _registered(cog):
    """Maps every name and alias of the cog's commands to its command."""
    return {name: cmd for cmd in cog.get_commands() for name in (cmd.name, *cmd.aliases)}


def _usages(text):
    """Returns each backticked `!name args` usage as (name, [args])."""
    return [(m.group(1), m.group(2).split()) for m in re.finditer(r"`!(\w+)([^`]*)`", text)]


async def _help_text(obijuan):
    cog = _cog(obijuan)
    ctx = _FakeCtx()
    await cog.obijuan.callback(cog, ctx)
    return cog, ctx.sent[0]


@pytest.mark.asyncio
async def test_help_names_only_registered_commands(obijuan):
    cog, text = await _help_text(obijuan)
    registered = _registered(cog)
    usages = _usages(text)
    assert usages
    missing = [name for name, _ in usages if name not in registered]
    assert missing == []


@pytest.mark.asyncio
async def test_help_shows_each_command_with_its_required_arguments(obijuan):
    cog, text = await _help_text(obijuan)
    registered = _registered(cog)
    for name, args in _usages(text):
        cmd = registered[name]
        required = [p for p in cmd.clean_params.values() if p.required]
        shown = [a for a in args if not a.startswith("[")]
        assert len(shown) >= len(required), f"!{name} help omits a required argument"


@pytest.mark.asyncio
async def test_help_documents_oestimate_as_a_job_description(obijuan):
    _, text = await _help_text(obijuan)
    assert "`!oestimate <job description>`" in text


@pytest.mark.asyncio
async def test_questcreate_hint_names_accept_with_a_price(obijuan, monkeypatch):
    monkeypatch.setattr(obijuan, "supabase", None)
    monkeypatch.setattr(obijuan, "QUESTS", {})
    cog = _cog(obijuan)
    ctx = _FakeCtx()
    await cog.questcreate.callback(cog, ctx, "kellie-mays", '"Kellie Mays"', title="Deck repair")
    (name, args), = _usages(ctx.sent[0])
    accept = _registered(cog)[name]
    assert accept.name == "accept"
    required = [p for p in accept.clean_params.values() if p.required]
    assert args == ["kellie-mays", "<price>"]
    assert len(args) == len(required)


def test_quest_timestamps_are_taken_when_the_quest_is_made(obijuan):
    before = dt.datetime.now(dt.timezone.utc)
    quest = obijuan.Quest(quest_id="q", customer_name="C", title="T")
    assert dt.datetime.fromisoformat(quest.created_at) >= before
    assert dt.datetime.fromisoformat(quest.updated_at) >= before

