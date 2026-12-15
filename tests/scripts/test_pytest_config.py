# ABOUTME: Pins the pytest-asyncio fixture loop scope so an upgrade cannot change it silently (#266).
# ABOUTME: Reads pyproject.toml with tomllib and runs pytest collection in a subprocess.
import subprocess
import sys
import tomllib
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
PYTEST = tomllib.loads((REPO / "pyproject.toml").read_text())["tool"]["pytest"]["ini_options"]


def test_async_fixture_loop_scope_is_function():
    assert PYTEST["asyncio_default_fixture_loop_scope"] == "function"


def test_pytest_asyncio_prints_no_loop_scope_deprecation():
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", "tests/unit/test_command_errors.py"],
        cwd=REPO,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "asyncio_default_fixture_loop_scope" not in result.stdout + result.stderr
