# ABOUTME: Regression tests for bug #395: the unit import fixtures load project modules fresh,
# ABOUTME: even when an earlier test folder (tests/integration) left its own copies in sys.modules.
import sys
import types


def _plant_stale_config(monkeypatch):
    """Caches a config module built under another suite's env, as the integration harness leaves it."""
    stale = types.ModuleType("config")
    vars(stale).update(AI_SETTINGS=types.SimpleNamespace(api_key="integration-dummy"), client=object())
    monkeypatch.setitem(sys.modules, "config", stale)
    return stale


def test_config_module_ignores_a_cached_config(monkeypatch, request):
    stale = _plant_stale_config(monkeypatch)
    config = request.getfixturevalue("config_module")()
    assert config is not stale
    assert config.AI_SETTINGS.api_key == "unit-dummy"


def test_bot_fixture_ignores_a_cached_config(monkeypatch, request):
    _plant_stale_config(monkeypatch)
    crudobot = request.getfixturevalue("crudobot")
    assert crudobot.AI_SETTINGS.api_key == "unit-dummy"


def test_bot_fixtures_in_one_test_share_their_modules(crudobot, chismebot):
    assert crudobot.insert_contact_note is chismebot.insert_contact_note
    assert sys.modules["bots.chismebot"] is chismebot
