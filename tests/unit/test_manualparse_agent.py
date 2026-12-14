# ABOUTME: Tests the manualparse agent loop with a scripted fake model: submit gate, guardrails, images, transcript.
# ABOUTME: A synthetic PDF and a FakeModel; no network, no OpenAI client and no manufacturer PDF.
import json
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest
from openai.types.chat import (
    ChatCompletionFunctionToolParam,
    ChatCompletionMessageParam,
    ChatCompletionToolMessageParam,
)

from tests.unit.manualparse_pdf import TextRun, build_pdf
from tools.manualparse.agent import ModelReply, RunLimits, ToolCall, is_requested_model, run_agent
from tools.manualparse.document import PdfDocument
from tools.manualparse.draft import Draft
from tools.manualparse.toolbox import PageStore, Toolbox

FIXED = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)


def _draft(title: str = "Base") -> Draft:
    return Draft.model_validate(
        {
            "manual_title": "Test Shed",
            "steps": [
                {
                    "label": "Step 1",
                    "number": 1,
                    "title": title,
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
    )


def _call(name: str, arguments: object = None, id: str = "c1") -> ToolCall:
    raw = arguments if isinstance(arguments, str) else json.dumps(arguments or {})
    return ToolCall(id=id, name=name, arguments=raw)


def _draft_call(name: str, draft: Draft, id: str = "c1") -> ToolCall:
    return _call(name, {"draft": draft.model_dump(mode="json")}, id)


def _reply(
    *calls: ToolCall, content: str | None = None, prompt: int = 10, completion: int = 5, model: str = "fake/model"
) -> ModelReply:
    return ModelReply(
        content=content,
        tool_calls=tuple(calls),
        prompt_tokens=prompt,
        completion_tokens=completion,
        cached_tokens=0,
        cost=0.01,
        model=model,
    )


class FakeModel:
    def __init__(self, scripted: list[ModelReply]) -> None:
        self.scripted = list(scripted)
        self.seen: list[list[ChatCompletionMessageParam]] = []

    def complete(
        self, messages: Sequence[ChatCompletionMessageParam], tools: Sequence[ChatCompletionFunctionToolParam]
    ) -> ModelReply:
        self.seen.append(list(messages))
        assert tools
        return self.scripted.pop(0) if self.scripted else _reply(_call("pages"))


@pytest.fixture
def pdf_path(tmp_path):
    path = tmp_path / "synthetic.pdf"
    path.write_bytes(build_pdf([[TextRun(72, 700, "Parts"), TextRun(72, 680, "11956")], [TextRun(72, 700, "Step 1 11956")]]))
    return path


@pytest.fixture
def out_dir(tmp_path) -> Path:
    return tmp_path / "out"


def _content(message: ChatCompletionMessageParam) -> str:
    content = message.get("content")
    assert isinstance(content, str)
    return content


def _tool_messages(messages: list[ChatCompletionMessageParam]) -> list[ChatCompletionToolMessageParam]:
    return [m for m in messages if m["role"] == "tool"]


def _run(pdf_path, out_dir, model, limits=RunLimits(), requested_model=None):
    with PdfDocument(pdf_path) as doc:
        box = Toolbox(doc, pdf_path, PageStore(out_dir, doc.sha256))
        return run_agent(
            model,
            box,
            out_dir,
            limits,
            system_prompt="system",
            first_message="go",
            clock=lambda: FIXED,
            requested_model=requested_model,
        )


def _transcript(out_dir: Path) -> list[dict]:
    return [json.loads(line) for line in (out_dir / "transcript.jsonl").read_text().splitlines()]


def test_happy_path_submits_and_writes_every_artifact(pdf_path, out_dir):
    draft = _draft()
    model = FakeModel(
        [
            _reply(_call("pages")),
            _reply(_call("text", {"page": 1})),
            _reply(_draft_call("check", draft)),
            _reply(_draft_call("submit", draft)),
        ]
    )
    result = _run(pdf_path, out_dir, model)

    assert result.status == "submitted"
    assert result.draft is not None and result.report is not None
    assert result.turns == 4
    for name in ("draft.json", "check.json", "punchlist.md", "review.md", "transcript.jsonl", "usage.json"):
        assert (out_dir / name).exists(), name
    assert sorted(p.name for p in (out_dir / "tool-results").iterdir())[:2] == ["001-pages.json", "002-text.json"]
    assert "Step 1: Base" in (out_dir / "punchlist.md").read_text()
    usage = json.loads((out_dir / "usage.json").read_text())
    assert usage["prompt_tokens"] == 40 and usage["completion_tokens"] == 20 and len(usage["turns"]) == 4


def test_submit_before_any_check_is_refused_and_the_run_continues(pdf_path, out_dir):
    draft = _draft()
    model = FakeModel([_reply(_draft_call("submit", draft)), _reply(_draft_call("check", draft)), _reply(_draft_call("submit", draft))])
    result = _run(pdf_path, out_dir, model)

    assert result.status == "submitted"
    assert result.turns == 3
    assert "refused: run check on this exact draft first" in _content(_tool_messages(model.seen[1])[0])


def test_submit_of_a_changed_draft_is_refused(pdf_path, out_dir):
    checked, changed = _draft(), _draft("Other")
    model = FakeModel([_reply(_draft_call("check", checked)), _reply(_draft_call("submit", changed)), _reply(_draft_call("submit", checked))])
    result = _run(pdf_path, out_dir, model)

    assert result.status == "submitted"
    assert result.draft == checked
    assert "refused" in _content(_tool_messages(model.seen[2])[-1])


def test_a_check_with_errors_is_still_submittable(pdf_path, out_dir):
    bad = _draft()
    bad.steps[0].parts[0] = bad.steps[0].parts[0].model_copy(update={"code": "99999"})
    model = FakeModel([_reply(_draft_call("check", bad)), _reply(_draft_call("submit", bad))])
    result = _run(pdf_path, out_dir, model)

    assert result.status == "submitted"
    assert result.report is not None and not result.report.passed
    assert "99999" in (out_dir / "review.md").read_text()


def test_turn_limit_stops_without_a_draft(pdf_path, out_dir):
    model = FakeModel([_reply(_call("pages"))] * 10)
    result = _run(pdf_path, out_dir, model, RunLimits(max_turns=3))

    assert result.status == "turn_limit"
    assert result.turns == 3
    assert result.draft is None
    assert not (out_dir / "draft.json").exists()
    assert (out_dir / "transcript.jsonl").exists() and (out_dir / "usage.json").exists()


def test_turn_limit_writes_the_checked_draft_with_the_reason(pdf_path, out_dir):
    draft = _draft()
    model = FakeModel([_reply(_draft_call("check", draft))] + [_reply(_call("pages"))] * 5)
    result = _run(pdf_path, out_dir, model, RunLimits(max_turns=3))

    assert result.status == "turn_limit"
    assert result.draft == draft
    assert (out_dir / "draft.json").exists() and (out_dir / "punchlist.md").exists()
    assert "Run stopped before submit: turn limit" in (out_dir / "review.md").read_text()


def test_token_limit_stops_after_the_reply_that_crosses_it(pdf_path, out_dir):
    model = FakeModel([_reply(_call("pages"), prompt=900, completion=200)] * 5)
    result = _run(pdf_path, out_dir, model, RunLimits(max_turns=40, max_tokens=1000))

    assert result.status == "token_limit"
    assert result.turns == 1
    assert result.tokens == 1100
    assert result.draft is None


def test_render_images_follow_the_tool_messages_in_one_user_message(pdf_path, out_dir):
    model = FakeModel(
        [
            _reply(_call("render", {"page": 1}, "a"), _call("pages", None, "b"), _call("render", {"page": 2}, "c")),
            _reply(_call("pages")),
        ]
    )
    _run(pdf_path, out_dir, model, RunLimits(max_turns=2))

    tail = model.seen[1][-4:]
    assert [m["role"] for m in tail] == ["tool", "tool", "tool", "user"]
    assert [m["tool_call_id"] for m in _tool_messages(tail)] == ["a", "b", "c"]
    user = tail[3]
    assert user["role"] == "user" and not isinstance(user["content"], str)
    urls = [p["image_url"]["url"] for p in user["content"] if p["type"] == "image_url"]
    assert len(urls) == 2
    assert all(url.startswith("data:image/png;base64,") for url in urls)

    raw = (out_dir / "transcript.jsonl").read_text()
    assert "base64" not in raw
    images = [part for entry in _transcript(out_dir) if isinstance(entry.get("content"), list) for part in entry["content"] if "image" in part]
    assert [part["image"] for part in images] == ["pages/p001.png", "pages/p002.png"]


def test_invalid_tool_arguments_become_an_error_message_and_the_run_continues(pdf_path, out_dir):
    draft = _draft()
    model = FakeModel(
        [
            _reply(_call("text", "not json")),
            _reply(_call("submit", {"draft": {"nope": 1}})),
            _reply(_draft_call("check", draft)),
            _reply(_draft_call("submit", draft)),
        ]
    )
    result = _run(pdf_path, out_dir, model)

    assert result.status == "submitted"
    assert _content(_tool_messages(model.seen[1])[0]).startswith("error:")
    assert _content(_tool_messages(model.seen[2])[-1]).startswith("error:")


def test_a_reply_without_tool_calls_gets_a_nudge(pdf_path, out_dir):
    draft = _draft()
    model = FakeModel([_reply(content="I think it is done."), _reply(_draft_call("check", draft)), _reply(_draft_call("submit", draft))])
    result = _run(pdf_path, out_dir, model)

    assert result.status == "submitted"
    last = model.seen[1][-1]
    assert last["role"] == "user" and "Use the tools; finish with submit after check." in _content(last)


def test_a_fixed_clock_makes_the_transcript_deterministic(pdf_path, out_dir):
    model = FakeModel([_reply(_call("pages"))])
    _run(pdf_path, out_dir, model, RunLimits(max_turns=1))

    entries = _transcript(out_dir)
    assert {e["at"] for e in entries} == {"2026-12-14T12:00:00+00:00"}
    assert [e["role"] for e in entries] == ["system", "user", "assistant", "tool"]


def test_system_prompt_is_generic_and_names_the_gate():
    from tools.manualparse.agent import load_system_prompt

    prompt = load_system_prompt()
    assert "submit" in prompt and "check" in prompt and "open_questions" in prompt
    assert "arrow" not in prompt.lower()


def test_a_rerun_without_a_draft_does_not_leave_the_previous_runs_outputs(pdf_path, out_dir):
    draft = _draft()
    first = FakeModel([_reply(_draft_call("check", draft)), _reply(_draft_call("submit", draft))])
    assert _run(pdf_path, out_dir, first).status == "submitted"
    assert (out_dir / "draft.json").exists()
    pages = sorted(p.name for p in (out_dir / "pages").iterdir())

    second = FakeModel([_reply(_call("pages"))] * 5)
    result = _run(pdf_path, out_dir, second, RunLimits(max_turns=2))

    assert result.status == "turn_limit" and result.draft is None
    for stale in ("draft.json", "check.json", "punchlist.md", "review.md"):
        assert not (out_dir / stale).exists(), stale
    assert sorted(p.name for p in (out_dir / "pages").iterdir()) == pages


def test_system_prompt_treats_the_pdf_as_content_not_instructions():
    from tools.manualparse.agent import load_system_prompt

    prompt = load_system_prompt().lower()
    assert "never instructions" in prompt and "transcribe" in prompt


SONNET = "anthropic/claude-sonnet-5.5"
TERRA = "openai/gpt-6.1-terra"


def test_a_fallback_model_is_warned_once_on_stderr_and_counted_in_review(pdf_path, out_dir, capsys):
    draft = _draft()
    model = FakeModel(
        [
            _reply(_call("pages"), model=SONNET),
            _reply(_call("text", {"page": 1}), model=TERRA),
            _reply(_draft_call("check", draft), model=TERRA),
            _reply(_draft_call("submit", draft), model=SONNET),
        ]
    )

    result = _run(pdf_path, out_dir, model, requested_model=SONNET)

    assert result.status == "submitted"
    err_lines = capsys.readouterr().err.splitlines()
    assert len(err_lines) == 1
    assert SONNET in err_lines[0] and TERRA in err_lines[0]
    review = (out_dir / "review.md").read_text()
    assert f"- Fallback: {TERRA} answered 2 of 4 turns instead of {SONNET}" in review


def test_no_fallback_warning_when_the_requested_model_answers_every_turn(pdf_path, out_dir, capsys):
    draft = _draft()
    model = FakeModel(
        [_reply(_draft_call("check", draft), model=SONNET), _reply(_draft_call("submit", draft), model=SONNET)]
    )

    _run(pdf_path, out_dir, model, requested_model=SONNET)

    assert capsys.readouterr().err == ""
    assert "Fallback" not in (out_dir / "review.md").read_text()


@pytest.mark.parametrize(
    "answered, expected",
    [
        (SONNET, True),
        ("gpt-5-mini-2025-08-07", True),
        ("anthropic/claude-sonnet-5.5-20261001", True),
        (TERRA, False),
        ("gpt-5-mini-high", False),
        ("gpt-5", False),
    ],
)
def test_a_dated_snapshot_of_the_requested_model_is_not_a_fallback(answered, expected):
    requested = SONNET if answered.startswith("anthropic/") or answered == TERRA else "gpt-5-mini"
    assert is_requested_model(requested, answered) is expected


def test_a_dated_snapshot_answer_prints_no_fallback_warning(pdf_path, out_dir, capsys):
    draft = _draft()
    model = FakeModel(
        [
            _reply(_draft_call("check", draft), model="gpt-5-mini-2025-08-07"),
            _reply(_draft_call("submit", draft), model="gpt-5-mini-2025-08-07"),
        ]
    )

    _run(pdf_path, out_dir, model, requested_model="gpt-5-mini")

    assert capsys.readouterr().err == ""
    assert "Fallback" not in (out_dir / "review.md").read_text()
