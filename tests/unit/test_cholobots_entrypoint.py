# ABOUTME: Static checks on the cholobots.py entry point, without importing it.
# ABOUTME: Importing cholobots needs config env vars and builds Supabase clients, so read its AST.
import ast
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[2] / "cholobots.py"


def _is_main_guard(node):
    return (
        isinstance(node, ast.If)
        and isinstance(node.test, ast.Compare)
        and isinstance(node.test.left, ast.Name)
        and node.test.left.id == "__name__"
        and any(isinstance(c, ast.Constant) and c.value == "__main__" for c in node.test.comparators)
    )


def _run_calls(nodes):
    return [
        n
        for top in nodes
        for n in ast.walk(top)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "run"
    ]


def test_cholobots_runs_bot_only_under_main_guard():
    body = ast.parse(SOURCE.read_text()).body
    guarded = [n for n in body if _is_main_guard(n)]
    unguarded = [
        n
        for n in body
        if not _is_main_guard(n) and not isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
    ]
    assert _run_calls(unguarded) == []
    assert len(_run_calls(guarded)) == 1


def _async_def(name):
    tree = ast.parse(SOURCE.read_text())
    return next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef) and n.name == name)


def _is_bot_event(decorator):
    return (
        isinstance(decorator, ast.Attribute)
        and decorator.attr == "event"
        and isinstance(decorator.value, ast.Name)
        and decorator.value.id == "bot"
    )


def test_cholobots_registers_on_command_error():
    func = _async_def("on_command_error")
    assert any(_is_bot_event(d) for d in func.decorator_list)
    awaited = [
        n.value.func.id
        for n in ast.walk(func)
        if isinstance(n, ast.Await) and isinstance(n.value, ast.Call) and isinstance(n.value.func, ast.Name)
    ]
    assert "handle_command_error" in awaited


def test_on_message_error_paths_send_nothing():
    func = _async_def("on_message")
    handlers = [n for n in ast.walk(func) if isinstance(n, ast.ExceptHandler)]
    sends = [
        n
        for handler in handlers
        for n in ast.walk(handler)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "send"
    ]
    assert sends == []


def test_cholobots_help_mentions_ref_code():
    func = _async_def("cholobots")
    strings = [n.value for n in ast.walk(func) if isinstance(n, ast.Constant) and isinstance(n.value, str)]
    assert any("ref code" in s and "Jon" in s for s in strings)
