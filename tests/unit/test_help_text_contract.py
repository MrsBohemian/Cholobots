# ABOUTME: Bug #20: each bot's help text names only commands that exist and covers every command the bot registers.
# ABOUTME: Reads the bot modules' AST, because importing them needs config env vars and builds Supabase clients.
import ast
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SOURCES = [ROOT / "cholobots.py", *sorted((ROOT / "bots").glob("*.py"))]

# Help command -> the module whose commands it must list. Obi Juan's help is tracked in its own issue.
HELP_COVERAGE = {
    "metichebot": "metichebot.py",
    "chismebot": "chismebot.py",
    "crudobot": "crudobot.py",
    "guardabot": "guardabot.py",
    "vueltabot": "vueltabot.py",
}
# Registered on purpose but deliberately left out of the help.
UNLISTED = {
    "gused",  # backward-compatible alias of !gremove
}
# Every persona's help command, which !cholobots points to.
PERSONA_HELP = ["metichebot", "chismebot", "guardabot", "crudobot", "obijuan", "vueltabot"]

MENTION = re.compile(r"`!([a-z]+)(?: ([a-z]+))?")


def _command_decorator(dec):
    if not (isinstance(dec, ast.Call) and isinstance(dec.func, ast.Attribute)):
        return None
    if dec.func.attr not in {"command", "group"}:
        return None
    keywords = {k.arg: k.value for k in dec.keywords}
    name = keywords.get("name")
    if not isinstance(name, ast.Constant):
        return None
    aliases = keywords.get("aliases")
    alias_names = [e.value for e in aliases.elts] if isinstance(aliases, ast.List) else []
    parent = dec.func.value.id if isinstance(dec.func.value, ast.Name) else None
    return name.value, alias_names, parent, dec.func.attr


def _commands():
    """Return top-level names by module, group name -> subcommands, help name -> function node, group functions."""
    by_module: dict[str, set[str]] = {}
    group_names: dict[str, str] = {}
    subcommands: dict[str, set[str]] = {}
    helps: dict[str, ast.AsyncFunctionDef] = {}
    for path in SOURCES:
        names = by_module.setdefault(path.name, set())
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, ast.AsyncFunctionDef):
                continue
            for dec in node.decorator_list:
                found = _command_decorator(dec)
                if found is None:
                    continue
                name, aliases, parent, kind = found
                if parent in group_names:
                    subcommands.setdefault(group_names[parent], set()).update([name, *aliases])
                    continue
                names.update([name, *aliases])
                helps.setdefault(name, node)
                if kind == "group":
                    group_names[node.name] = name
    return by_module, subcommands, helps, set(group_names)


BY_MODULE, SUBCOMMANDS, HELPS, GROUP_FUNCTIONS = _commands()
ALL_COMMANDS = set().union(*BY_MODULE.values())


def _strings(node):
    return [n.value for n in ast.walk(node) if isinstance(n, ast.Constant) and isinstance(n.value, str)]


def _help_text(name):
    return "\n".join(_strings(HELPS[name]))


@pytest.mark.parametrize("help_name", [*HELP_COVERAGE, "crudo", "cholobots"])
def test_help_mentions_only_real_commands(help_name):
    text = _help_text(help_name)
    for command, sub in MENTION.findall(text):
        assert command in ALL_COMMANDS, f"!{help_name} advertises !{command}, which does not exist"
        if command in SUBCOMMANDS and sub:
            assert sub in SUBCOMMANDS[command], f"!{help_name} advertises !{command} {sub}, which does not exist"


def test_metichebot_module_docstring_mentions_only_real_commands():
    doc = ast.get_docstring(ast.parse((ROOT / "bots" / "metichebot.py").read_text())) or ""
    for command in re.findall(r"!([a-z]+)", doc):
        assert command in ALL_COMMANDS, f"metichebot.py docstring mentions !{command}, which does not exist"


@pytest.mark.parametrize("help_name,module", HELP_COVERAGE.items())
def test_help_lists_every_command(help_name, module):
    text = _help_text(help_name)
    for node in ast.walk(ast.parse((ROOT / "bots" / module).read_text())):
        if not isinstance(node, ast.AsyncFunctionDef):
            continue
        for dec in node.decorator_list:
            found = _command_decorator(dec)
            if found is None or found[2] in GROUP_FUNCTIONS:
                continue
            name, aliases = found[0], found[1]
            if name == help_name or name in UNLISTED:
                continue
            assert any(re.search(rf"!{n}\b", text) for n in [name, *aliases]), f"!{help_name} leaves out !{name}"


def test_chismebot_help_lists_stove_alias():
    assert "`!stove`" in _help_text("chismebot")


def test_cholobots_points_to_every_persona_help():
    text = _help_text("cholobots")
    missing = [name for name in PERSONA_HELP if f"`!{name}`" not in text]
    assert missing == []


@pytest.mark.parametrize("help_name", [*HELP_COVERAGE, "crudo", "cholobots"])
def test_each_help_message_fits_in_one_discord_message(help_name):
    sends = [
        n
        for n in ast.walk(HELPS[help_name])
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "send"
    ]
    assert sends
    for send in sends:
        assert sum(len(s) for arg in send.args for s in _strings(arg)) <= 2000
