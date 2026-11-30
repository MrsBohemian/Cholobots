# ABOUTME: Pins how config.py resolves the AI provider settings from the AI_* variables and the legacy OpenAI names.
# ABOUTME: resolve_ai_settings is pure; the client test imports config under a dummy environment.
import ast
import dataclasses
import sys
from pathlib import Path

import pytest

from tests.ai_env import AI_ENV_NAMES

CONFIG_PY = Path(__file__).resolve().parents[2] / "config.py"
SCRIPTS_DIR = Path(__file__).resolve().parents[2] / "scripts"

INPUTS = (
    "api_key",
    "openai_api_key",
    "base_url",
    "model",
    "receipt_model",
    "legacy_receipt_model",
    "summary_model",
    "summary_reasoning_effort",
)


@pytest.fixture
def resolve(config_module):
    config = config_module()

    def call(**overrides):
        values = {name: None for name in INPUTS}
        values.update(overrides)
        return config.resolve_ai_settings(**values)

    return call


def test_ai_key_falls_back_to_openai_key(resolve):
    assert resolve(openai_api_key="sk-openai").api_key == "sk-openai"


def test_ai_key_wins_over_openai_key(resolve):
    assert resolve(api_key="or-key", openai_api_key="sk-openai").api_key == "or-key"


@pytest.mark.parametrize("blank", ["", "   "])
def test_empty_values_count_as_unset(resolve, blank):
    settings = resolve(
        api_key=blank,
        openai_api_key="sk-openai",
        base_url=blank,
        model=blank,
        receipt_model=blank,
        legacy_receipt_model=blank,
        summary_model=blank,
        summary_reasoning_effort=blank,
    )
    assert settings == resolve(openai_api_key="sk-openai")


@pytest.mark.parametrize("blank", [None, "", "  "])
def test_missing_key_raises_naming_both_variables(resolve, blank):
    with pytest.raises(RuntimeError) as error:
        resolve(api_key=blank, openai_api_key=blank)
    assert "AI_API_KEY" in str(error.value)
    assert "OPENAI_API_KEY" in str(error.value)


def test_defaults_match_production_today(resolve):
    settings = resolve(openai_api_key="sk-openai")
    assert settings.base_url is None
    assert settings.receipt_model == "gpt-5-mini"
    assert settings.summary_model == "gpt-5-mini"
    assert settings.summary_reasoning_effort == "low"


@pytest.mark.parametrize(
    "inputs, expected",
    [
        (dict(receipt_model="a", legacy_receipt_model="b", model="c"), "a"),
        (dict(legacy_receipt_model="b", model="c"), "b"),
        (dict(model="c"), "c"),
    ],
    ids=["ai-receipt-model-wins", "legacy-crudobot-name-next", "ai-model-last"],
)
def test_receipt_model_precedence(resolve, inputs, expected):
    assert resolve(api_key="k", **inputs).receipt_model == expected


@pytest.mark.parametrize(
    "inputs, expected",
    [(dict(summary_model="a", model="c"), "a"), (dict(model="c"), "c")],
    ids=["ai-summary-model-wins", "ai-model-next"],
)
def test_summary_model_precedence(resolve, inputs, expected):
    assert resolve(api_key="k", **inputs).summary_model == expected


def test_model_applies_to_both_calls(resolve):
    settings = resolve(api_key="k", model="openai/gpt-5-mini")
    assert settings.receipt_model == settings.summary_model == "openai/gpt-5-mini"


def test_base_url_is_kept(resolve):
    assert (
        resolve(api_key="k", base_url=" https://openrouter.ai/api/v1 ").base_url
        == "https://openrouter.ai/api/v1"
    )


@pytest.mark.parametrize(
    "effort", ["none", "minimal", "low", "medium", "high", "xhigh", "max"]
)
def test_reasoning_effort_accepts_every_documented_value(resolve, effort):
    assert resolve(api_key="k", summary_reasoning_effort=effort).summary_reasoning_effort == effort


def test_reasoning_effort_omit_means_no_parameter(resolve):
    assert resolve(api_key="k", summary_reasoning_effort="omit").summary_reasoning_effort is None


@pytest.mark.parametrize("spelling, expected", [("Low", "low"), (" HIGH ", "high"), ("Omit", None)])
def test_reasoning_effort_ignores_case_and_whitespace(resolve, spelling, expected):
    settings = resolve(api_key="k", summary_reasoning_effort=spelling)
    assert settings.summary_reasoning_effort == expected


def test_preflight_accepts_exactly_the_reasoning_efforts_config_accepts(config_module):
    config = config_module()
    sys.path.insert(0, str(SCRIPTS_DIR))
    try:
        import check_local_env
    finally:
        sys.path.remove(str(SCRIPTS_DIR))
    assert set(check_local_env.REASONING_EFFORTS) == {
        *config.REASONING_EFFORTS,
        config.OMIT_REASONING_EFFORT,
    }


def test_invalid_reasoning_effort_raises_listing_allowed_values(resolve):
    with pytest.raises(RuntimeError) as error:
        resolve(api_key="k", summary_reasoning_effort="bogus")
    message = str(error.value)
    assert "bogus" in message
    for allowed in ("none", "minimal", "low", "medium", "high", "xhigh", "max", "omit"):
        assert allowed in message


def test_settings_are_frozen(resolve):
    settings = resolve(api_key="k")
    with pytest.raises(dataclasses.FrozenInstanceError):
        settings.api_key = "other"


def test_client_uses_configured_base_url(config_module, monkeypatch):
    monkeypatch.setenv("AI_BASE_URL", "https://openrouter.ai/api/v1")
    config = config_module()
    assert str(config.client.base_url).startswith("https://openrouter.ai/api/v1")


def test_module_settings_read_the_legacy_key(config_module, monkeypatch):
    monkeypatch.delenv("AI_API_KEY")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-legacy")
    config = config_module()
    assert config.AI_SETTINGS.api_key == "sk-legacy"


def _env_names_read_by_config():
    names = set()
    for node in ast.walk(ast.parse(CONFIG_PY.read_text(encoding="utf-8"))):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "getenv"
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
        ):
            names.add(node.args[0].value)
    return names


def test_ai_env_names_match_what_config_reads():
    non_ai = {"DISCORD_TOKEN", "GUARDABOT_DB"}
    assert set(AI_ENV_NAMES) == _env_names_read_by_config() - non_ai, (
        "tests/ai_env.py AI_ENV_NAMES must list every AI variable config.py reads; "
        "a story that adds one (e.g. #284) adds it there"
    )


@pytest.fixture
def exported_ai_settings(monkeypatch):
    monkeypatch.setenv("AI_SUMMARY_REASONING_EFFORT", "bogus")
    monkeypatch.setenv("AI_RECEIPT_MODEL", "vendor/other")
    monkeypatch.setenv("AI_BASE_URL", "http://127.0.0.1:9")


def test_crudobot_fixture_ignores_exported_ai_settings(exported_ai_settings, crudobot):
    settings = crudobot.AI_SETTINGS
    assert settings.receipt_model == "gpt-5-mini"
    assert settings.summary_reasoning_effort == "low"
    assert settings.base_url is None
