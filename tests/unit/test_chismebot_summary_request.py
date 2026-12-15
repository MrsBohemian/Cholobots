# ABOUTME: Pins the Chat Completions request synthesize_summary sends and how it falls back on empty or failed output.
# ABOUTME: Fakes chismebot.client and imports chismebot through the unit `chismebot` fixture; no network, no Supabase.
import dataclasses
from types import SimpleNamespace

from openai import omit

CONTACT = {"name": "Chisme Probe", "chisme_summary": "Old summary"}


class FakeOpenAI:
    def __init__(self, content=None, choices=True, error=None, finish_reason="stop"):
        self.calls = []
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._complete))
        self._content = content
        self._choices = choices
        self._error = error
        self._finish_reason = finish_reason

    def _complete(self, **kwargs):
        self.calls.append(kwargs)
        if self._error is not None:
            raise self._error
        if not self._choices:
            return SimpleNamespace(choices=[])
        message = SimpleNamespace(content=self._content)
        return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason=self._finish_reason)])


def test_summary_request_uses_configured_model_effort_and_token_cap(chismebot, monkeypatch):
    fake = FakeOpenAI("New summary")
    monkeypatch.setattr(chismebot, "client", fake)
    monkeypatch.setattr(
        chismebot,
        "AI_SETTINGS",
        dataclasses.replace(chismebot.AI_SETTINGS, summary_model="vendor/model", summary_reasoning_effort="high"),
    )

    assert chismebot.synthesize_summary(CONTACT, "Called back") == "New summary"

    assert len(fake.calls) == 1
    request = fake.calls[0]
    assert request["model"] == "vendor/model"
    assert request["reasoning_effort"] == "high"
    assert request["max_completion_tokens"] == chismebot.SUMMARY_MAX_COMPLETION_TOKENS
    # Reasoning tokens count against the cap; 500 left gpt-5-mini with empty content (bug #11).
    assert request["max_completion_tokens"] >= 2000
    assert [m["role"] for m in request["messages"]] == ["system", "user"]
    assert "Old summary" in request["messages"][1]["content"]
    assert "Called back" in request["messages"][1]["content"]


def test_summary_request_omits_reasoning_effort_when_configured(chismebot, monkeypatch):
    fake = FakeOpenAI("New summary")
    monkeypatch.setattr(chismebot, "client", fake)
    monkeypatch.setattr(
        chismebot,
        "AI_SETTINGS",
        dataclasses.replace(chismebot.AI_SETTINGS, summary_reasoning_effort=None),
    )

    chismebot.synthesize_summary(CONTACT, "Called back")

    assert fake.calls[0]["reasoning_effort"] is omit


def test_summary_falls_back_to_old_summary_and_note_when_content_is_empty(chismebot, monkeypatch):
    monkeypatch.setattr(chismebot, "client", FakeOpenAI("   "))

    assert chismebot.synthesize_summary(CONTACT, "Called back") == "Old summary\nCalled back"


def test_summary_falls_back_when_no_choices_are_returned(chismebot, monkeypatch):
    monkeypatch.setattr(chismebot, "client", FakeOpenAI(choices=False))

    assert chismebot.synthesize_summary(CONTACT, "Called back") == "Old summary\nCalled back"


def test_summary_falls_back_when_the_request_fails(chismebot, monkeypatch):
    monkeypatch.setattr(chismebot, "client", FakeOpenAI(error=RuntimeError("provider down")))

    assert chismebot.synthesize_summary(CONTACT, "Called back") == "Old summary\nCalled back"


def test_empty_summary_is_logged_with_finish_reason(chismebot, monkeypatch, capsys):
    monkeypatch.setattr(chismebot, "client", FakeOpenAI("", finish_reason="length"))

    chismebot.synthesize_summary(CONTACT, "Called back")

    err = capsys.readouterr().err
    assert "empty summary" in err
    assert "length" in err


def test_failed_summary_request_is_logged(chismebot, monkeypatch, capsys):
    monkeypatch.setattr(chismebot, "client", FakeOpenAI(error=RuntimeError("provider down")))

    chismebot.synthesize_summary(CONTACT, "Called back")

    assert "provider down" in capsys.readouterr().err


def test_fallback_keeps_the_newest_note_when_the_summary_is_full(chismebot, monkeypatch):
    monkeypatch.setattr(chismebot, "client", FakeOpenAI(""))
    contact = {"name": "Chisme Probe", "chisme_summary": "x" * chismebot.SUMMARY_MAX_CHARS}

    summary = chismebot.synthesize_summary(contact, "Newest note")

    assert len(summary) == chismebot.SUMMARY_MAX_CHARS
    assert summary.endswith("\nNewest note")


def test_failed_request_fallback_keeps_the_newest_note(chismebot, monkeypatch):
    monkeypatch.setattr(chismebot, "client", FakeOpenAI(error=RuntimeError("provider down")))
    contact = {"name": "Chisme Probe", "chisme_summary": "x" * chismebot.SUMMARY_MAX_CHARS}

    assert chismebot.synthesize_summary(contact, "Newest note").endswith("\nNewest note")
