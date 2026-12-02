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


def _on_ready(tree):
    return next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef) and n.name == "on_ready")


def _walk_outside_nested_defs(node):
    """Yields the nodes of a function body, not descending into nested function definitions."""
    for child in ast.iter_child_nodes(node):
        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            continue
        yield child
        yield from _walk_outside_nested_defs(child)


def _call_name(call):
    func = call.func
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def test_on_ready_runs_every_step_through_run_startup_steps():
    on_ready = _on_ready(ast.parse(SOURCE.read_text()))

    direct = list(_walk_outside_nested_defs(on_ready))
    awaited = [n.value for n in direct if isinstance(n, ast.Await)]
    assert [_call_name(c) for c in awaited if isinstance(c, ast.Call)] == ["run_startup_steps"]
    assert len(awaited) == 1

    direct_calls = {_call_name(n) for n in direct if isinstance(n, ast.Call)}
    assert not direct_calls & {"load_extension", "setup_obijuan", "create_task", "start_loop"}

    runner_call = awaited[0]
    assert isinstance(runner_call, ast.Call)
    step_names = {
        elt.elts[1].id
        for arg in runner_call.args
        if isinstance(arg, ast.List)
        for elt in arg.elts
        if isinstance(elt, ast.Tuple) and len(elt.elts) == 2 and isinstance(elt.elts[1], ast.Name)
    }
    nested = {
        n.name: n for n in on_ready.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    scheduler_steps = [
        name
        for name in step_names
        if name in nested
        and any(isinstance(c, ast.Call) and _call_name(c) == "start_loop" for c in ast.walk(nested[name]))
    ]
    assert scheduler_steps, "no step passed to run_startup_steps starts the Metichebot scheduler"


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
