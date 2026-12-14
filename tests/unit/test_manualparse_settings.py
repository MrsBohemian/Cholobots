# ABOUTME: Pins how manualparse picks its API key, base URL and model (AI_MANUAL_MODEL, then AI_MODEL).
# ABOUTME: The .env loader is patched to a recorder; nothing reads the real .env or the network.
import dotenv
import pytest

from tools.manualparse import settings


def _settings(**overrides):
    values = {
        "api_key": "key",
        "openai_api_key": None,
        "base_url": None,
        "model": None,
        "manual_model": None,
    }
    values.update(overrides)
    return settings.manual_settings(**values)


def test_manual_model_wins_over_ai_model():
    result = _settings(manual_model="anthropic/claude-sonnet-5.5", model="other")
    assert result.model == "anthropic/claude-sonnet-5.5"
    assert result.model_from_fallback is False


@pytest.mark.parametrize("blank", [None, "", "   "])
def test_blank_manual_model_falls_back_to_ai_model(blank):
    result = _settings(manual_model=blank, model="my-model")
    assert result.model == "my-model"
    assert result.model_from_fallback is True


def test_key_and_base_url_follow_the_shared_rules():
    result = _settings(api_key=" ", openai_api_key="legacy", base_url=" https://openrouter.ai/api/v1 ")
    assert result.api_key == "legacy"
    assert result.base_url == "https://openrouter.ai/api/v1"


def test_missing_key_raises_the_same_message_as_config():
    with pytest.raises(RuntimeError, match=r"AI_API_KEY \(or OPENAI_API_KEY\) is missing"):
        _settings(api_key=None, openai_api_key="")


def test_load_manual_settings_loads_dotenv_with_override_then_reads_env(monkeypatch):
    calls = []
    monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **k: calls.append(k) or True)
    monkeypatch.setenv("AI_API_KEY", "env-key")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setenv("AI_BASE_URL", "https://openrouter.ai/api/v1")
    monkeypatch.setenv("AI_MODEL", "base-model")
    monkeypatch.setenv("AI_MANUAL_MODEL", "manual-model")

    result = settings.load_manual_settings()

    assert calls == [{"override": True}]
    assert result == settings.ManualSettings(
        api_key="env-key",
        base_url="https://openrouter.ai/api/v1",
        model="manual-model",
        model_from_fallback=False,
    )


def test_importing_the_settings_module_does_not_import_config(monkeypatch):
    import importlib
    import sys

    import tools.manualparse

    # The module is already cached from this file's top-level import, so drop it (and what it could pull
    # in) and import it again; monkeypatch restores sys.modules and the package attribute afterwards.
    monkeypatch.setattr(tools.manualparse, "settings", settings)
    for name in ("config", "ai_settings", "tools.manualparse.settings"):
        monkeypatch.delitem(sys.modules, name, raising=False)

    importlib.import_module("tools.manualparse.settings")

    assert "config" not in sys.modules
