# ABOUTME: The real ChatModel for `manualparse run`: Chat Completions through an OpenAI-compatible client.
# ABOUTME: OpenRouter-only request fields and the prompt-cache breakpoint are built (and sent only to OpenRouter) here; tests use a recording stand-in.
from __future__ import annotations

from collections.abc import Sequence
from typing import Literal, TypedDict
from urllib.parse import urlparse

from openai import OpenAI
from openai.types.chat import (
    ChatCompletionContentPartTextParam,
    ChatCompletionFunctionToolParam,
    ChatCompletionMessageParam,
    ChatCompletionSystemMessageParam,
)

from tools.manualparse.agent import ModelReply, ToolCall

FALLBACK_MODELS = ("openai/gpt-6.1-terra",)
# OpenRouter prices an uncapped request at the model's full output limit, so a small balance rejects the
# requested model and the cheaper fallback answers instead. 8,000 fits the largest draft written in one turn.
# OpenRouter takes it as max_tokens; OpenAI's own API rejects that for reasoning models and wants
# max_completion_tokens, which every current OpenAI chat model accepts.
MAX_TOKENS_PER_TURN = 8000
OPENROUTER_HOST = "openrouter.ai"


class ProviderRouting(TypedDict):
    order: list[str]
    allow_fallbacks: bool
    require_parameters: bool
    data_collection: Literal["deny", "allow"]


class UsageOptions(TypedDict):
    include: bool


class RequestExtras(TypedDict):
    models: list[str]
    provider: ProviderRouting
    usage: UsageOptions


class CacheControl(TypedDict):
    type: Literal["ephemeral"]


class CachedTextPart(ChatCompletionContentPartTextParam, total=False):
    cache_control: CacheControl


def is_openrouter(base_url: str | None) -> bool:
    if not base_url:
        return False
    return (urlparse(base_url).hostname or "").lower() == OPENROUTER_HOST


def request_extras(base_url: str | None) -> RequestExtras | None:
    if not is_openrouter(base_url):
        return None
    return {
        "models": list(FALLBACK_MODELS),
        "provider": {
            "order": ["anthropic", "google-vertex"],
            "allow_fallbacks": True,
            "require_parameters": True,
            "data_collection": "deny",
        },
        "usage": {"include": True},
    }


def cached_system_message(text: str) -> ChatCompletionSystemMessageParam:
    part: CachedTextPart = {"type": "text", "text": text, "cache_control": {"type": "ephemeral"}}
    return {"role": "system", "content": [part]}


def _with_cached_system(messages: Sequence[ChatCompletionMessageParam]) -> list[ChatCompletionMessageParam]:
    sent = list(messages)
    if sent and sent[0]["role"] == "system":
        content = sent[0].get("content")
        if isinstance(content, str):
            sent[0] = cached_system_message(content)
    return sent


class OpenAIChatModel:
    def __init__(self, client: OpenAI, model: str, base_url: str | None) -> None:
        self._client = client
        self._model = model
        self._base_url = base_url

    def complete(
        self, messages: Sequence[ChatCompletionMessageParam], tools: Sequence[ChatCompletionFunctionToolParam]
    ) -> ModelReply:
        if is_openrouter(self._base_url):
            response = self._client.chat.completions.create(
                model=self._model,
                messages=_with_cached_system(messages),
                tools=list(tools),
                tool_choice="auto",
                max_tokens=MAX_TOKENS_PER_TURN,
                extra_body=request_extras(self._base_url),
            )
        else:
            response = self._client.chat.completions.create(
                model=self._model,
                messages=list(messages),
                tools=list(tools),
                tool_choice="auto",
                max_completion_tokens=MAX_TOKENS_PER_TURN,
                extra_body=None,
            )
        message = response.choices[0].message
        calls = tuple(
            ToolCall(call.id, call.function.name, call.function.arguments)
            for call in message.tool_calls or ()
            if call.type == "function"
        )
        usage = response.usage
        cost = None
        cached = 0
        if usage is not None:
            extra = usage.model_extra or {}
            raw_cost = extra.get("cost")
            cost = float(raw_cost) if isinstance(raw_cost, (int, float)) else None
            if usage.prompt_tokens_details is not None:
                cached = usage.prompt_tokens_details.cached_tokens or 0
        return ModelReply(
            content=message.content,
            tool_calls=calls,
            prompt_tokens=usage.prompt_tokens if usage else 0,
            completion_tokens=usage.completion_tokens if usage else 0,
            cached_tokens=cached,
            cost=cost,
            model=response.model,
        )
