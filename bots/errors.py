# ABOUTME: Reply builders, ref codes and logging for command and listener failures.
# ABOUTME: Side-effect free (no config, supabase or bot imports) so tests import it directly.
import difflib
import secrets
import sys
import traceback
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

import discord
from discord.ext import commands

MAX_REPLY_CHARS = 1900
SAFETY_LINE = "If it was saving something, check it before you try again."


@dataclass(frozen=True)
class Voice:
    name: str
    failure_opener: str
    usage_opener: str


VOICES: dict[str, Voice] = {
    "metichebot": Voice("Metichebot", "Ay, that didn't go through, mija.", "Órale, `!{cmd}` needs a little more:"),
    "chismebot": Voice("Chismebot", "Ay mija, se me cayó el chisme 😩", "Mija, I need more tea for `!{cmd}`:"),
    "guardabot": Voice("Guardabot", "…my precious didn't make it to the shelf.", "…`!{cmd}` needs more:"),
    "crudobot": Voice("Crudobot", "Couldn't finish that one, compa.", "`!{cmd}` needs more:"),
    "obijuan": Voice("Obi Juan", "Ese, the quest board glitched.", "Ese, `!{cmd}` goes like this:"),
    "vueltabot": Voice("Vueltabot", "Híjole, that vuelta broke down 🛻", "Homie, `!{cmd}` goes like this:"),
    "cholobots": Voice(
        "Cholobots",
        "Simón... something broke, but the Cholobots stayed alive.",
        "Simón, `!{cmd}` needs a little more:",
    ),
}

MODULE_OWNERS = {f"bots.{name}": name for name in ("metichebot", "chismebot", "guardabot", "crudobot", "obijuan", "vueltabot")}

LISTENER_REPLIES = {
    "chisme": "Ay, that didn't save 😩 Your {noun} is still open. Send it again, or type `cancel`.",
    "metiche_time": "That time block didn't save, mijo. Your day is still running. Send it again so I log it.",
    "metiche_time_saved": (
        "Your time block is saved, but a later step failed, mijo. "
        "Don't resend it, or it would be logged twice. Tell Jon the ref if the numbers look off."
    ),
    "metiche_mdice": "That reason didn't save, mijo. Send the reason again so I log it.",
    "crudo_receipt": (
        "Couldn't finish saving that receipt, and part of it may already be saved. "
        "Check the project's receipts before you reply SAVE again, or reply CANCEL to drop it."
    ),
}


def owner_for_module(module: str | None) -> str:
    return MODULE_OWNERS.get(module or "", "cholobots")


def owner_of(command: commands.Command | None) -> str:
    if command is None:
        return "cholobots"
    return owner_for_module(getattr(command.callback, "__module__", None))


def new_ref() -> str:
    return secrets.token_hex(3)


def _clip(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _inline(text: str, limit: int) -> str:
    """Clip user text and drop backticks so it cannot close the inline-code span it is shown in."""
    return _clip(text.replace("`", "'"), limit)


def is_delivery_error(exc: BaseException) -> bool:
    """True when the step's own work already completed, so its state must not be rewound.

    That is a failed Discord send or edit, or an exception tagged by mark_persisted().
    """
    return isinstance(exc, discord.DiscordException) or bool(getattr(exc, "work_persisted", False))


def mark_persisted(exc: BaseException) -> BaseException:
    """Tag an exception raised after a write landed, so the listener keeps state and warns against a resend."""
    setattr(exc, "work_persisted", True)
    return exc


def failure_reply(owner: str, command_name: str, ref: str) -> str:
    voice = VOICES.get(owner, VOICES["cholobots"])
    name = _inline(command_name, 100)
    return (
        f"{voice.failure_opener} I couldn't finish `!{name}`.\n"
        f"{SAFETY_LINE}\n"
        f"Still broken? Tell Jon: ref `{ref}`"
    )


def listener_failure_reply(flow: str, ref: str, noun: str = "") -> str:
    body = LISTENER_REPLIES[flow].format(noun=_clip(noun or "request", 100))
    return f"{body}\nRef `{ref}`"


def log_failure(
    ref: str,
    where: str,
    author: object,
    author_id: int | None,
    channel: object,
    exc: BaseException,
    kind: str = "COMMAND ERROR",
) -> None:
    print(f"[{kind} ref={ref}] {where} by {author} ({author_id}) in #{channel}", file=sys.stderr, flush=True)
    traceback.print_exception(exc, file=sys.stderr)


async def safe_send(target, text: str, ref: str | None) -> None:
    try:
        await target.send(_clip(text, MAX_REPLY_CHARS), allowed_mentions=discord.AllowedMentions.none())
    except Exception as send_exc:
        print(f"[ERROR REPLY FAILED ref={ref}] {send_exc!r}", file=sys.stderr, flush=True)


# command name -> (usage, example) for commands whose signature exposes internal parameter names
USAGE_OVERRIDES: dict[str, tuple[str, str]] = {
    "mdice": ("<person> <what they said>", "!mdice Daniel I'm too tired to start the deck"),
    "mping": ("<minutes|off>", "!mping 30"),
    "oclockin": ("<customer> [project]", "!oclockin Kellie Deck"),
    "questcreate": ('<quest> "<customer name>" <title>', '!questcreate kellie-mays "Kellie Mays" Deck stabilization'),
    "accept": ("<quest> <price>", "!accept 12 450"),
    "questinfo": ("<quest>", "!questinfo kellie-mays"),
    "setquest": ("<quest> <field> <value>", "!setquest kellie-mays location 123 Main St"),
    "sitevisit": ("<quest>", "!sitevisit kellie-mays"),
    "note": ("<quest> <type> <note>", "!note kellie-mays budget customer can phase the work"),
    "update": ("<quest> <update>", "!update kellie-mays framing done, decking tomorrow"),
    "materials": ("<quest> [materials note]", "!materials kellie-mays joist hangers and exterior screws"),
    "oestimate": ("<job description>", "!oestimate customer supplied pergola kit installation in backyard"),
    "payout": ("<quest> <worker> <amount> [notes]", "!payout kellie-mays Daniel 600 final payment"),
    "ownertime": ("<quest> <days> [notes]", "!ownertime kellie-mays 1.5 site prep"),
    "labor": ("<quest>", "!labor kellie-mays"),
    "questdone": ("<quest>", "!questdone kellie-mays"),
    "paid": ("<quest>", "!paid kellie-mays"),
}

PARAM_LABELS = {
    "quest_id": "quest",
    "accepted_price": "price",
    "item_id": "item number",
    "gig_id": "gig number",
}


def usage_line(command: commands.Command) -> str:
    name = command.qualified_name
    if name in USAGE_OVERRIDES:
        usage, example = USAGE_OVERRIDES[name]
        return f"`!{name} {usage}`, like `{example}`"
    return f"`!{name} {command.signature}`".replace(" `", "`")


def usage_reply(owner: str, command: commands.Command) -> str:
    voice = VOICES.get(owner, VOICES["cholobots"])
    opener = voice.usage_opener.format(cmd=command.qualified_name)
    return f"{opener}\n  {usage_line(command)}"


def param_label(param: commands.Parameter | None) -> str:
    if param is None:
        return ""
    return PARAM_LABELS.get(param.name, param.name.replace("_", " "))


def bad_argument_reply(owner: str, command: commands.Command, param: commands.Parameter | None) -> str:
    voice = VOICES.get(owner, VOICES["cholobots"])
    opener = voice.usage_opener.format(cmd=command.qualified_name)
    label = param_label(param)
    if param is None:
        problem = "I couldn't read one of those."
    elif param.annotation in (int, float):
        problem = f"The {label} has to be a number."
    else:
        problem = f"I couldn't read the {label}."
    return f"{opener}\n{problem}\n  {usage_line(command)}"


# 0.75 is the design value: it catches one-letter slips on 5+ letter names (mtody) without pairing unrelated short names.
SUGGEST_CUTOFF = 0.75
# Words Chismebot's session listener already answers, so a reply here would be a second one.
LISTENER_WORDS = frozenset({"stop", "cancel"})  # the listener also takes bare "nevermind"/"never mind", but never with a `!`


def suggest_command(name: str, candidates: Iterable[str], cutoff: float = SUGGEST_CUTOFF) -> str | None:
    matches = difflib.get_close_matches(name.lower(), list(candidates), n=1, cutoff=cutoff)
    return matches[0] if matches else None


def not_found_reply(name: str, all_commands: Mapping[str, commands.Command]) -> str | None:
    if name.lower() in LISTENER_WORDS or not any(ch.isalpha() for ch in name):
        return None
    shown = _inline(name, 100)
    match = suggest_command(name, all_commands)
    if match is None:
        voice = VOICES["cholobots"]
        return f"{voice.name}: No conozco `!{shown}`. Run `!cholobots` to see who does what."
    voice = VOICES[owner_of(all_commands[match])]
    return f"{voice.name}: No conozco `!{shown}`. Did you mean `!{match}`?"


def _has_own_handler(ctx: commands.Context) -> bool:
    command = ctx.command
    if command is not None and command.has_error_handler():
        return True
    return ctx.cog is not None and ctx.cog.has_error_handler()


async def _dispatch_command_error(ctx: commands.Context, error: commands.CommandError) -> None:
    if _has_own_handler(ctx):
        return
    if isinstance(error, commands.CommandNotFound):
        text = not_found_reply(ctx.invoked_with or "", ctx.bot.all_commands)
        if text is not None:
            await safe_send(ctx, text, None)
        return
    command = ctx.command
    if isinstance(error, commands.UserInputError) and command is not None:
        owner = owner_of(command)
        if isinstance(error, commands.BadArgument):
            text = bad_argument_reply(owner, command, ctx.current_parameter)
        else:
            text = usage_reply(owner, command)
        print(
            f"[COMMAND USAGE] !{command.qualified_name} by {ctx.author} ({getattr(ctx.author, 'id', None)}) "
            f"in #{ctx.channel}: {type(error).__name__}",
            file=sys.stderr,
            flush=True,
        )
        await safe_send(ctx, text, None)
        return
    original = getattr(error, "original", error)
    ref = new_ref()
    name = command.qualified_name if command is not None else (ctx.invoked_with or "?")
    log_failure(ref, f"!{name}", ctx.author, getattr(ctx.author, "id", None), ctx.channel, original)
    await safe_send(ctx, failure_reply(owner_of(command), name, ref), ref)


async def handle_command_error(ctx: commands.Context, error: commands.CommandError) -> None:
    """Answer a failed command with at most one reply; never raises."""
    try:
        await _dispatch_command_error(ctx, error)
    except Exception as handler_exc:
        print(f"[HANDLER ERROR] {handler_exc!r}", file=sys.stderr, flush=True)
        traceback.print_exception(handler_exc, file=sys.stderr)
