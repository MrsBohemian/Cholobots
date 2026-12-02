# ABOUTME: Unit tests for bots/startup.py, the runner that keeps one failing on_ready step from stopping the rest.
# ABOUTME: The module is standard library only, so it is imported directly with no env, config or Supabase stub.
import asyncio

import pytest


def _recording_step(calls, name):
    async def step():
        calls.append(name)

    return step


def _failing_step(exc):
    async def step():
        raise exc

    return step


def test_run_startup_steps_runs_later_steps_after_a_failure():
    from bots.startup import run_startup_steps

    calls = []
    asyncio.run(
        run_startup_steps(
            [
                ("a", _recording_step(calls, "a")),
                ("boom", _failing_step(ValueError("invalid literal for int()"))),
                ("scheduler", _recording_step(calls, "scheduler")),
            ]
        )
    )

    assert calls == ["a", "scheduler"]


def test_run_startup_steps_returns_failed_step_names():
    from bots.startup import run_startup_steps

    calls = []
    failed = asyncio.run(
        run_startup_steps(
            [
                ("first", _failing_step(RuntimeError("one"))),
                ("ok", _recording_step(calls, "ok")),
                ("second", _failing_step(KeyError("two"))),
                ("last", _recording_step(calls, "last")),
            ]
        )
    )

    assert failed == ["first", "second"]
    assert calls == ["ok", "last"]


def test_run_startup_steps_returns_empty_when_all_steps_succeed():
    from bots.startup import run_startup_steps

    calls = []
    failed = asyncio.run(
        run_startup_steps([("a", _recording_step(calls, "a")), ("b", _recording_step(calls, "b"))])
    )

    assert failed == []
    assert calls == ["a", "b"]


def test_run_startup_steps_logs_failing_step_name_and_traceback_to_stderr(capsys):
    from bots.startup import run_startup_steps

    asyncio.run(run_startup_steps([("boom", _failing_step(ValueError("invalid literal for int()")))]))

    out, err = capsys.readouterr()
    assert "[STARTUP ERROR] boom failed" in err
    assert "Traceback" in err
    assert "invalid literal for int()" in err
    assert out == ""


def test_run_startup_steps_lets_cancellation_propagate():
    from bots.startup import run_startup_steps

    calls = []
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(
            run_startup_steps(
                [
                    ("cancelled", _failing_step(asyncio.CancelledError())),
                    ("later", _recording_step(calls, "later")),
                ]
            )
        )

    assert calls == []
