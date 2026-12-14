# ABOUTME: The unattended loop behind `manualparse run`: a model drives the toolbox until it submits a checked draft.
# ABOUTME: Written against the ChatModel protocol so tests script it; guardrails, submit gate and transcript live here.
from __future__ import annotations

import base64
import dataclasses
import json
import re
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Literal, Protocol

from openai.types.chat import (
    ChatCompletionAssistantMessageParam,
    ChatCompletionContentPartImageParam,
    ChatCompletionContentPartTextParam,
    ChatCompletionFunctionToolParam,
    ChatCompletionMessageFunctionToolCallParam,
    ChatCompletionMessageParam,
    ChatCompletionSystemMessageParam,
    ChatCompletionToolMessageParam,
    ChatCompletionUserMessageParam,
)
from pydantic import ValidationError

from tools.manualparse import write as writing
from tools.manualparse.check import CheckReport
from tools.manualparse.draft import Draft, save_draft
from tools.manualparse.toolbox import CheckArgs, SubmitArgs, Toolbox, chat_tools

NUDGE = "Use the tools; finish with submit after check."
REFUSED = "refused: run check on this exact draft first"
EXIT_SUBMITTED = 0
EXIT_STOPPED_WITH_DRAFT = 2
EXIT_STOPPED_NO_DRAFT = 3

Status = Literal["submitted", "turn_limit", "token_limit"]
_SNAPSHOT_SUFFIX = re.compile(r"-(?:\d{4}-\d{2}-\d{2}|\d{8})$")
_REASONS = {"turn_limit": "turn limit", "token_limit": "token limit"}


@dataclass(frozen=True)
class ToolCall:
    id: str
    name: str
    arguments: str


@dataclass(frozen=True)
class ModelReply:
    content: str | None
    tool_calls: tuple[ToolCall, ...]
    prompt_tokens: int
    completion_tokens: int
    cached_tokens: int
    cost: float | None
    model: str | None


class ChatModel(Protocol):
    def complete(
        self, messages: Sequence[ChatCompletionMessageParam], tools: Sequence[ChatCompletionFunctionToolParam]
    ) -> ModelReply: ...


def is_requested_model(requested: str, answered: str) -> bool:
    """True for the requested id or a dated snapshot of it (OpenAI answers `gpt-5-mini` as `gpt-5-mini-2025-08-07`)."""
    return _SNAPSHOT_SUFFIX.sub("", answered) == requested


@dataclass(frozen=True)
class RunLimits:
    max_turns: int = 40
    max_tokens: int = 2_000_000


@dataclass(frozen=True)
class RunResult:
    status: Status
    draft: Draft | None
    report: CheckReport | None
    turns: int
    tokens: int
    cost: float | None

    @property
    def exit_code(self) -> int:
        if self.status == "submitted":
            return EXIT_SUBMITTED
        return EXIT_STOPPED_WITH_DRAFT if self.draft is not None else EXIT_STOPPED_NO_DRAFT


@dataclass
class _Usage:
    turns: list[dict[str, object]] = field(default_factory=list)
    prompt_tokens: int = 0
    completion_tokens: int = 0
    cached_tokens: int = 0
    costs: list[float] = field(default_factory=list)
    model: str | None = None
    requested_model: str | None = None
    fallback_models: list[str] = field(default_factory=list)
    fallback_turns: int = 0

    def add(self, reply: ModelReply) -> None:
        self.prompt_tokens += reply.prompt_tokens
        self.completion_tokens += reply.completion_tokens
        self.cached_tokens += reply.cached_tokens
        if reply.cost is not None:
            self.costs.append(reply.cost)
        self.model = reply.model or self.model
        if self.requested_model and reply.model and not is_requested_model(self.requested_model, reply.model):
            if not self.fallback_turns:
                print(
                    f"manualparse: warning: requested {self.requested_model} but {reply.model} answered turn "
                    f"{len(self.turns) + 1}; review.md counts the fallback turns",
                    file=sys.stderr,
                )
            self.fallback_turns += 1
            if reply.model not in self.fallback_models:
                self.fallback_models.append(reply.model)
        self.turns.append(
            {
                "turn": len(self.turns) + 1,
                "prompt_tokens": reply.prompt_tokens,
                "completion_tokens": reply.completion_tokens,
                "cached_tokens": reply.cached_tokens,
                "cost": reply.cost,
                "model": reply.model,
            }
        )

    @property
    def total(self) -> int:
        return self.prompt_tokens + self.completion_tokens

    @property
    def cost(self) -> float | None:
        return sum(self.costs) if self.costs else None


class _Transcript:
    def __init__(self, out_dir: Path, clock: Callable[[], datetime]) -> None:
        self._path = out_dir / "transcript.jsonl"
        self._path.write_text("", encoding="utf-8")
        self._clock = clock

    def add(self, role: str, **fields: object) -> None:
        entry = {"at": self._clock().isoformat(), "role": role, **fields}
        with self._path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry, ensure_ascii=False) + "\n")


def _tool_message(call_id: str, text: str) -> ChatCompletionToolMessageParam:
    return {"role": "tool", "tool_call_id": call_id, "content": text}


def _assistant_message(reply: ModelReply) -> ChatCompletionAssistantMessageParam:
    message: ChatCompletionAssistantMessageParam = {"role": "assistant", "content": reply.content}
    if reply.tool_calls:
        calls: list[ChatCompletionMessageFunctionToolCallParam] = [
            {"id": c.id, "type": "function", "function": {"name": c.name, "arguments": c.arguments}}
            for c in reply.tool_calls
        ]
        message["tool_calls"] = calls
    return message


def _image_message(images: list[tuple[Path, bytes]]) -> ChatCompletionUserMessageParam:
    parts: list[ChatCompletionContentPartTextParam | ChatCompletionContentPartImageParam] = [
        {"type": "text", "text": "The page images you asked to render, in order."}
    ]
    for _, data in images:
        encoded = base64.b64encode(data).decode("ascii")
        parts.append({"type": "image_url", "image_url": {"url": f"data:image/png;base64,{encoded}"}})
    return {"role": "user", "content": parts}


_RUN_OUTPUTS = ("draft.json", "check.json", "punchlist.md", "review.md")


def run_agent(
    model: ChatModel,
    toolbox: Toolbox,
    out_dir: Path,
    limits: RunLimits,
    system_prompt: str,
    first_message: str,
    clock: Callable[[], datetime],
    template: Path = writing.DEFAULT_TEMPLATE,
    requested_model: str | None = None,
) -> RunResult:
    out_dir.mkdir(parents=True, exist_ok=True)
    for stale in _RUN_OUTPUTS:  # a rerun into the same --out must not leave the last run's draft behind
        (out_dir / stale).unlink(missing_ok=True)
    results_dir = out_dir / "tool-results"
    results_dir.mkdir(exist_ok=True)
    transcript = _Transcript(out_dir, clock)
    tools = chat_tools()
    usage = _Usage(requested_model=requested_model)
    checked: dict[str, tuple[Draft, CheckReport]] = {}
    last_checked: tuple[Draft, CheckReport] | None = None
    result_count = 0

    system: ChatCompletionSystemMessageParam = {"role": "system", "content": system_prompt}
    first: ChatCompletionUserMessageParam = {"role": "user", "content": first_message}
    messages: list[ChatCompletionMessageParam] = [system, first]
    transcript.add("system", content=system_prompt)
    transcript.add("user", content=first_message)

    def finish(status: Status, submitted: tuple[Draft, CheckReport] | None) -> RunResult:
        final = submitted or last_checked
        draft = report = None
        if final is not None:
            draft, report = final
            save_draft(draft, out_dir / "draft.json")
            (out_dir / "check.json").write_text(
                json.dumps(dataclasses.asdict(report), indent=2) + "\n", encoding="utf-8"
            )
            summary = writing.RunSummary(
                model=usage.model or "unknown",
                turns=len(usage.turns),
                prompt_tokens=usage.prompt_tokens,
                completion_tokens=usage.completion_tokens,
                cost_usd=usage.cost,
                requested_model=requested_model,
                fallback_models=tuple(usage.fallback_models),
                fallback_turns=usage.fallback_turns,
            )
            writing.write(draft, out_dir, template=template, report=report, run=summary)
            if status != "submitted":
                _note_stop(out_dir / "review.md", f"{_REASONS[status]} after {len(usage.turns)} turns")
        (out_dir / "usage.json").write_text(
            json.dumps(
                {
                    "model": usage.model,
                    "prompt_tokens": usage.prompt_tokens,
                    "completion_tokens": usage.completion_tokens,
                    "cached_tokens": usage.cached_tokens,
                    "cost": usage.cost,
                    "turns": usage.turns,
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        return RunResult(status, draft, report, len(usage.turns), usage.total, usage.cost)

    while len(usage.turns) < limits.max_turns:
        reply = model.complete(messages, tools)
        usage.add(reply)
        messages.append(_assistant_message(reply))
        transcript.add(
            "assistant",
            content=reply.content,
            tool_calls=[{"id": c.id, "name": c.name, "arguments": c.arguments} for c in reply.tool_calls],
        )
        if usage.total > limits.max_tokens:
            return finish("token_limit", None)

        if not reply.tool_calls:
            messages.append({"role": "user", "content": NUDGE})
            transcript.add("user", content=NUDGE)
            continue

        images: list[tuple[Path, bytes]] = []
        for call in reply.tool_calls:
            accepted: tuple[Draft, CheckReport] | None = None
            if call.name == "submit":
                text = REFUSED
                try:
                    args = SubmitArgs.model_validate_json(call.arguments.strip() or "{}")
                except ValidationError as exc:
                    text = f"error: invalid arguments for submit: {exc}"
                else:
                    found = checked.get(args.draft.canonical_hash())
                    if found is not None:
                        text, accepted = "submitted", found
            else:
                outcome = toolbox.call(call.name, call.arguments)
                text = outcome.text
                if outcome.check_report is not None:
                    draft = CheckArgs.model_validate_json(call.arguments).draft
                    last_checked = checked[outcome.check_report.draft_hash] = (draft, outcome.check_report)
                if outcome.image_png is not None and outcome.image_path is not None:
                    images.append((outcome.image_path, outcome.image_png))

            result_count += 1
            (results_dir / f"{result_count:03d}-{call.name}.json").write_text(
                json.dumps({"call_id": call.id, "arguments": call.arguments, "result": text}, ensure_ascii=False, indent=2)
                + "\n",
                encoding="utf-8",
            )
            messages.append(_tool_message(call.id, text))
            transcript.add("tool", tool_call_id=call.id, name=call.name, content=text)
            if accepted is not None:
                return finish("submitted", accepted)

        if images:
            messages.append(_image_message(images))
            transcript.add(
                "user",
                content=[{"type": "text", "text": "page images"}]
                + [{"image": path.relative_to(out_dir).as_posix()} for path, _ in images],
            )

    return finish("turn_limit", None)


def _note_stop(review: Path, reason: str) -> None:
    heading, _, rest = review.read_text(encoding="utf-8").partition("\n")
    review.write_text(f"{heading}\n\nRun stopped before submit: {reason}.\n{rest}", encoding="utf-8")


def load_system_prompt() -> str:
    return (Path(__file__).resolve().parent / "prompts" / "system.md").read_text(encoding="utf-8")
