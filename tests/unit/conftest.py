# ABOUTME: Unit fixtures for importing a bot module with no network: dummy env, no .env, a stub Supabase client.
# ABOUTME: Project modules are imported fresh and dropped afterwards, so neither the stub nor an earlier suite's copies leak.
import contextlib
import importlib
import sys
import urllib.request
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
PROJECT_PACKAGES = ("config", "bots", "db", "ai_settings", "tools")

if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tests.ai_env import use_default_ai_env  # noqa: E402


class _NoSupabase:
    """Stands in for the client crudobot builds at import; any query is a bug in a unit test."""

    def table(self, name):
        raise AssertionError(f"unit test touched Supabase table {name!r}; use tests/integration")


def _no_network(*args, **kwargs):
    raise AssertionError("unit tests must not open network connections")


def _is_project_module(name):
    return any(name == pkg or name.startswith(pkg + ".") for pkg in PROJECT_PACKAGES)


_fresh_depth = 0


@contextlib.contextmanager
def _fresh_project_modules():
    """Imports run against no cached project module; afterwards the new ones go and the cached ones come back.

    tests/integration imports config and the bots under its own env, so a cached copy would ignore this test's env.
    Only the outermost fixture swaps, so fixtures in one test share a module graph (crudobot binds chismebot names).
    """
    global _fresh_depth
    if _fresh_depth:
        _fresh_depth += 1
        try:
            yield
        finally:
            _fresh_depth -= 1
        return
    cached = {name: module for name, module in sys.modules.items() if _is_project_module(name)}
    for name in cached:
        del sys.modules[name]
    _fresh_depth = 1
    try:
        yield
    finally:
        _fresh_depth = 0
        for name in [name for name in sys.modules if _is_project_module(name)]:
            del sys.modules[name]
        sys.modules.update(cached)


def _import_bot(monkeypatch, module_name):
    """Imports a bot module under a dummy env with no .env, a stub Supabase client and no network."""
    import dotenv
    import supabase

    monkeypatch.setenv("DISCORD_TOKEN", "unit-dummy")
    use_default_ai_env(monkeypatch, "unit-dummy")
    monkeypatch.setenv("SUPABASE_URL", "http://127.0.0.1:1")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "unit-dummy")
    monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **k: False)
    monkeypatch.setattr(supabase, "create_client", lambda *a, **k: _NoSupabase())
    monkeypatch.setattr(urllib.request, "urlopen", _no_network)

    with _fresh_project_modules():
        module = importlib.import_module(module_name)
        monkeypatch.setattr(module, "supabase", _NoSupabase())
        yield module


@pytest.fixture
def crudobot(monkeypatch):
    yield from _import_bot(monkeypatch, "bots.crudobot")


@pytest.fixture
def chismebot(monkeypatch):
    yield from _import_bot(monkeypatch, "bots.chismebot")


@pytest.fixture
def guardabot(monkeypatch):
    yield from _import_bot(monkeypatch, "bots.guardabot")


@pytest.fixture
def obijuan(monkeypatch):
    yield from _import_bot(monkeypatch, "bots.obijuan")


@pytest.fixture
def config_module(monkeypatch):
    """Returns a loader that imports config under a clean AI environment; extra setenv calls go before it."""
    import dotenv

    use_default_ai_env(monkeypatch, "unit-dummy")
    monkeypatch.setenv("DISCORD_TOKEN", "unit-dummy")
    monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **k: False)

    def load():
        return importlib.import_module("config")

    with _fresh_project_modules():
        yield load


@pytest.fixture
def metichebot(monkeypatch):
    yield from _import_bot(monkeypatch, "bots.metichebot")
