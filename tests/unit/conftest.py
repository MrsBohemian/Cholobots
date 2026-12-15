# ABOUTME: Unit fixtures for importing a bot module with no network: dummy env, no .env, a stub Supabase client.
# ABOUTME: Bot modules imported here are dropped from sys.modules afterwards so the stub never leaks into later tests.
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

    before = set(sys.modules)
    module = importlib.import_module(module_name)
    monkeypatch.setattr(module, "supabase", _NoSupabase())
    yield module
    for name in set(sys.modules) - before:
        if _is_project_module(name):
            del sys.modules[name]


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

    before = set(sys.modules)

    def load():
        return importlib.import_module("config")

    yield load
    for name in set(sys.modules) - before:
        if _is_project_module(name):
            del sys.modules[name]


@pytest.fixture
def metichebot(monkeypatch):
    yield from _import_bot(monkeypatch, "bots.metichebot")


@pytest.fixture
def obijuan(monkeypatch):
    yield from _import_bot(monkeypatch, "bots.obijuan")
