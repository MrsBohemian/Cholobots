# ABOUTME: Pins the Chat Completions request parse_receipt_with_openai sends, so typing refactors cannot change it.
# ABOUTME: Fakes crudobot.client and imports crudobot through the unit `crudobot` fixture; no network, no Supabase.
import dataclasses
import json
from types import SimpleNamespace

import pytest

PARSED = {"vendor": "Fake Hardware Supply 207", "transaction_type": "purchase", "items": []}


class FakeOpenAI:
    def __init__(self, content, refusal=None):
        self.calls = []
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._complete))
        self._message = SimpleNamespace(content=content, refusal=refusal)

    def _complete(self, **kwargs):
        self.calls.append(kwargs)
        return SimpleNamespace(choices=[SimpleNamespace(message=self._message)])


def test_image_receipt_request_matches_the_contract(crudobot, monkeypatch):
    fake = FakeOpenAI(json.dumps(PARSED))
    monkeypatch.setattr(crudobot, "client", fake)

    result = crudobot.parse_receipt_with_openai("r.png", "image/png", b"\x89PNG fake")

    assert len(fake.calls) == 1
    kwargs = fake.calls[0]
    assert set(kwargs) == {"model", "messages", "response_format"}
    assert kwargs["model"] == crudobot.AI_SETTINGS.receipt_model
    assert len(kwargs["messages"]) == 1
    assert kwargs["messages"][0]["role"] == "user"
    content = kwargs["messages"][0]["content"]
    assert content[0] == {
        "type": "image_url",
        "image_url": {"url": "data:image/png;base64,iVBORyBmYWtl", "detail": "high"},
    }
    assert content[1]["type"] == "text"
    assert content[1]["text"].startswith("Extract this contractor purchase or return receipt")
    assert kwargs["response_format"] == {
        "type": "json_schema",
        "json_schema": {
            "name": "crudobot_contractor_receipt",
            "strict": True,
            "schema": crudobot.RECEIPT_JSON_SCHEMA,
        },
    }
    assert result["vendor"] == "Fake Hardware Supply 207"


def test_pdf_receipt_is_sent_inline_as_a_file_part(crudobot, monkeypatch):
    fake = FakeOpenAI(json.dumps(PARSED))
    monkeypatch.setattr(crudobot, "client", fake)

    crudobot.parse_receipt_with_openai("r.pdf", "application/pdf", b"%PDF-1.4 test")

    assert len(fake.calls) == 1
    content = fake.calls[0]["messages"][0]["content"]
    assert content[0] == {
        "type": "file",
        "file": {"filename": "r.pdf", "file_data": "data:application/pdf;base64,JVBERi0xLjQgdGVzdA=="},
    }


OPENROUTER = "https://openrouter.ai/api/v1"


def _use_base_url(crudobot, monkeypatch, base_url):
    monkeypatch.setattr(crudobot, "AI_SETTINGS", dataclasses.replace(crudobot.AI_SETTINGS, base_url=base_url))


def test_pdf_receipt_through_openrouter_asks_for_the_ocr_engine(crudobot, monkeypatch):
    # Bug #304: OpenRouter's default PDF handling read nothing from an image-only PDF.
    fake = FakeOpenAI(json.dumps(PARSED))
    monkeypatch.setattr(crudobot, "client", fake)
    _use_base_url(crudobot, monkeypatch, OPENROUTER)

    crudobot.parse_receipt_with_openai("r.pdf", "application/pdf", b"%PDF-1.4 test")

    kwargs = fake.calls[0]
    assert kwargs["extra_body"] == {"plugins": [{"id": "file-parser", "pdf": {"engine": "mistral-ocr"}}]}
    assert kwargs["messages"][0]["content"][0]["type"] == "file"


@pytest.mark.parametrize("base_url", [None, "https://api.openai.com/v1", "https://example.test/openrouter.ai/v1"])
def test_pdf_receipt_off_openrouter_sends_no_plugins(crudobot, monkeypatch, base_url):
    fake = FakeOpenAI(json.dumps(PARSED))
    monkeypatch.setattr(crudobot, "client", fake)
    _use_base_url(crudobot, monkeypatch, base_url)

    crudobot.parse_receipt_with_openai("r.pdf", "application/pdf", b"%PDF-1.4 test")

    assert set(fake.calls[0]) == {"model", "messages", "response_format"}


def test_image_receipt_through_openrouter_sends_no_plugins(crudobot, monkeypatch):
    fake = FakeOpenAI(json.dumps(PARSED))
    monkeypatch.setattr(crudobot, "client", fake)
    _use_base_url(crudobot, monkeypatch, OPENROUTER)

    crudobot.parse_receipt_with_openai("r.png", "image/png", b"\x89PNG fake")

    assert set(fake.calls[0]) == {"model", "messages", "response_format"}


def test_refusal_raises(crudobot, monkeypatch):
    monkeypatch.setattr(crudobot, "client", FakeOpenAI(None, refusal="no"))

    with pytest.raises(ValueError, match="refused"):
        crudobot.parse_receipt_with_openai("r.png", "image/png", b"\x89PNG fake")


def test_empty_parser_output_raises(crudobot, monkeypatch):
    monkeypatch.setattr(crudobot, "client", FakeOpenAI(""))

    with pytest.raises(ValueError, match="returned no data"):
        crudobot.parse_receipt_with_openai("r.png", "image/png", b"\x89PNG fake")
