# ABOUTME: Pins ai_settings.py as the side-effect-free home of the AI settings code that config.py re-exports.
# ABOUTME: Also covers resolve_manual_model, the model precedence used by tools/manualparse.
import importlib
import sys

import pytest

from tests.ai_env import AI_ENV_NAMES

MOVED_NAMES = (
    "AISettings",
    "resolve_ai_settings",
    "DEFAULT_AI_MODEL",
    "OMIT_REASONING_EFFORT",
    "REASONING_EFFORTS",
    "DEFAULT_SUMMARY_REASONING_EFFORT",
)


def test_ai_settings_imports_without_env_or_dotenv(monkeypatch):
    import dotenv

    monkeypatch.delenv("DISCORD_TOKEN", raising=False)
    for name in AI_ENV_NAMES:
        monkeypatch.delenv(name, raising=False)

    def boom(*args, **kwargs):
        raise AssertionError("ai_settings must not load .env")

    monkeypatch.setattr(dotenv, "load_dotenv", boom)
    before = set(sys.modules)
    try:
        module = importlib.import_module("ai_settings")
        assert module.resolve_manual_model(manual_model=None, model=None) == module.DEFAULT_AI_MODEL
    finally:
        for name in set(sys.modules) - before:
            if name == "ai_settings":
                del sys.modules[name]


def test_config_reexports_the_same_objects(config_module):
    config = config_module()
    ai_settings = importlib.import_module("ai_settings")
    for name in MOVED_NAMES:
        assert getattr(config, name) is getattr(ai_settings, name), name


@pytest.mark.parametrize(
    ("manual_model", "model", "expected"),
    [
        ("manual-x", "base-y", "manual-x"),
        ("", "base-y", "base-y"),
        ("   ", "base-y", "base-y"),
        (None, "base-y", "base-y"),
        ("", "", None),
        (None, None, None),
        ("  manual-x  ", None, "manual-x"),
        (None, "  base-y ", "base-y"),
    ],
)
def test_resolve_manual_model_precedence(manual_model, model, expected):
    ai_settings = importlib.import_module("ai_settings")
    expected = expected or ai_settings.DEFAULT_AI_MODEL
    assert ai_settings.resolve_manual_model(manual_model=manual_model, model=model) == expected
