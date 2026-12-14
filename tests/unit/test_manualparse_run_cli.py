# ABOUTME: Tests `manualparse run`: settings warnings, model wiring, template pass-through and the summary line.
# ABOUTME: The settings loader, the OpenAI client class and the model class are replaced; nothing leaves the process.
import dataclasses
import json

import pytest

from tests.unit.manualparse_pdf import TextRun, build_pdf
from tools.manualparse import __main__ as cli
from tools.manualparse.agent import ModelReply, ToolCall
from tools.manualparse.settings import ManualSettings

DRAFT = {
    "manual_title": "Test Shed",
    "steps": [
        {
            "label": "Step 1",
            "number": 1,
            "title": "Base",
            "task": "Build the base",
            "source_pages": [2],
            "parts": [{"code": "11956", "name": "Base", "quantity": 1}],
        }
    ],
    "parts_table": {
        "source_pages": [1],
        "entries": [{"code": "11956", "name": "Base", "quantity": 1, "kind": "part"}],
    },
}


def _reply(name, arguments):
    call = ToolCall("c", name, json.dumps(arguments))
    return ModelReply(None, (call,), 10, 5, 0, 0.02, "fake/model")


class RecordingClient:
    """Stands in for openai.OpenAI, which run imports at call time; it records the arguments and does nothing."""

    built: list[dict] = []

    def __init__(self, **kwargs):
        RecordingClient.built.append(kwargs)


class ScriptedModel:
    """Answers as the requested model unless `answered_by` names another one (a provider fallback)."""

    built: list[tuple] = []
    answered_by: str | None = None

    def __init__(self, client, model, base_url):
        assert isinstance(client, RecordingClient)
        ScriptedModel.built.append((model, base_url))
        self.model = ScriptedModel.answered_by or model
        self.script = [_reply("check", {"draft": DRAFT}), _reply("submit", {"draft": DRAFT})]

    def complete(self, messages, tools):
        return dataclasses.replace(self.script.pop(0), model=self.model)


@pytest.fixture
def pdf_path(tmp_path):
    path = tmp_path / "m.pdf"
    path.write_bytes(
        build_pdf([[TextRun(72, 700, "Parts"), TextRun(72, 680, "11956")], [TextRun(72, 700, "Step 1 11956")]])
    )
    return path


def _install(monkeypatch, *, base_url="https://openrouter.ai/api/v1", model="m", model_from_fallback=False):
    settings = ManualSettings("unit-dummy", base_url, model, model_from_fallback)
    ScriptedModel.built = []
    ScriptedModel.answered_by = None
    RecordingClient.built = []
    monkeypatch.setattr(cli, "load_manual_settings", lambda: settings)
    monkeypatch.setattr("openai.OpenAI", RecordingClient)
    monkeypatch.setattr(cli, "OpenAIChatModel", ScriptedModel)


def test_run_submits_and_prints_a_summary(monkeypatch, pdf_path, tmp_path, capsys):
    _install(monkeypatch)
    out = tmp_path / "out"

    code = cli.main(["run", str(pdf_path), "--out", str(out)])

    captured = capsys.readouterr()
    assert code == 0
    assert (out / "punchlist.md").exists()
    assert "submitted" in captured.out
    assert "2 turns" in captured.out
    assert str(out) in captured.out
    assert captured.err == ""
    assert ScriptedModel.built == [("m", "https://openrouter.ai/api/v1")]
    assert RecordingClient.built == [{"api_key": "unit-dummy", "base_url": "https://openrouter.ai/api/v1"}]


def test_run_warns_when_the_model_is_the_ai_model_fallback(monkeypatch, pdf_path, tmp_path, capsys):
    _install(monkeypatch, model="gpt-x", model_from_fallback=True)
    cli.main(["run", str(pdf_path), "--out", str(tmp_path / "out")])
    err = capsys.readouterr().err
    assert "AI_MANUAL_MODEL is not set; using AI_MODEL=gpt-x" in err
    assert "anthropic/claude-sonnet-5.5" in err


def test_run_warns_when_the_endpoint_is_not_openrouter(monkeypatch, pdf_path, tmp_path, capsys):
    _install(monkeypatch, base_url=None)
    cli.main(["run", str(pdf_path), "--out", str(tmp_path / "out")])
    err = capsys.readouterr().err
    assert "OpenRouter-only and were left out" in err
    assert "prompt-cache" in err


def test_run_warns_and_records_when_a_fallback_model_answers(monkeypatch, pdf_path, tmp_path, capsys):
    _install(monkeypatch, model="anthropic/claude-sonnet-5.5")
    ScriptedModel.answered_by = "openai/gpt-6.1-terra"
    out = tmp_path / "out"

    cli.main(["run", str(pdf_path), "--out", str(out)])

    err = capsys.readouterr().err
    assert "anthropic/claude-sonnet-5.5" in err and "openai/gpt-6.1-terra" in err
    review = (out / "review.md").read_text(encoding="utf-8")
    assert "- Fallback: openai/gpt-6.1-terra answered 2 of 2 turns instead of anthropic/claude-sonnet-5.5" in review


def test_run_uses_the_given_template(monkeypatch, pdf_path, tmp_path):
    _install(monkeypatch)
    template = tmp_path / "opening.txt"
    template.write_text("Walk the site\n", encoding="utf-8")
    out = tmp_path / "out"

    cli.main(["run", str(pdf_path), "--out", str(out), "--template", str(template)])

    punchlist = (out / "punchlist.md").read_text(encoding="utf-8")
    assert "Walk the site" in punchlist
    assert "check access to site" not in punchlist.lower()


def test_run_without_a_key_is_a_one_line_error(monkeypatch, pdf_path, tmp_path, capsys):
    def missing():
        raise RuntimeError("AI_API_KEY (or OPENAI_API_KEY) is missing. Check your .env file.")

    monkeypatch.setattr(cli, "load_manual_settings", missing)

    code = cli.main(["run", str(pdf_path), "--out", str(tmp_path / "out")])

    assert code == 2
    assert capsys.readouterr().err == "manualparse: AI_API_KEY (or OPENAI_API_KEY) is missing. Check your .env file.\n"
