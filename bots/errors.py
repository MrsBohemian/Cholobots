# ABOUTME: Reply builders, ref codes and logging for command and listener failures.
# ABOUTME: Side-effect free (no config, supabase or bot imports) so tests import it directly.
import secrets
import sys
import traceback
from dataclasses import dataclass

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
    "metiche_mdice": "That reason didn't save, mijo. Send the reason again so I log it.",
    "crudo_receipt": "Couldn't save that receipt, it's still waiting for you. Reply SAVE to try again or CANCEL to drop it.",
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


def failure_reply(owner: str, command_name: str, ref: str) -> str:
    voice = VOICES.get(owner, VOICES["cholobots"])
    name = _clip(command_name, 100)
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
        await target.send(_clip(text, MAX_REPLY_CHARS))
    except Exception as send_exc:
        print(f"[ERROR REPLY FAILED ref={ref}] {send_exc!r}", file=sys.stderr, flush=True)
