# ABOUTME: Pins the OpenRouter adapter's request body and reply mapping against a recording stand-in.
# ABOUTME: No network: chat.completions.create is replaced and every other request hits a refusing transport.
import json
from types import SimpleNamespace

import httpx2
import pytest
from openai import OpenAI
from openai.types.chat import ChatCompletion

from tools.manualparse import openrouter
from tools.manualparse.agent import ModelReply, ToolCall
from tools.manualparse.toolbox import chat_tools

OPENROUTER = "https://openrouter.ai/api/v1"


def _completion(*, tool_calls=None, usage=None, content=None):
    return ChatCompletion.model_validate(
        {
            "id": "gen-1",
            "object": "chat.completion",
            "created": 0,
            "model": "anthropic/claude-sonnet-5.5",
            "choices": [
                {
                    "index": 0,
                    "finish_reason": "tool_calls" if tool_calls else "stop",
                    "message": {"role": "assistant", "content": content, "tool_calls": tool_calls},
                }
            ],
            "usage": usage,
        }
    )


def _tool_call(call_id, name, arguments):
    return {"id": call_id, "type": "function", "function": {"name": name, "arguments": arguments}}


class RecordingCompletions:
    def __init__(self, response):
        self.response = response
        self.requests = []

    def create(self, **kwargs):
        self.requests.append(kwargs)
        return self.response


def _refuse(request: httpx2.Request) -> httpx2.Response:
    raise AssertionError(f"unit tests must not open network connections: {request.method} {request.url}")


def _model(response, base_url=OPENROUTER):
    # The adapter is typed to take an OpenAI client. Only chat.completions.create is replaced; any other
    # endpoint the adapter might call hits this transport and fails instead of reaching the provider.
    offline = httpx2.Client(transport=httpx2.MockTransport(_refuse))
    client = OpenAI(api_key="unit-dummy", base_url=base_url, http_client=offline, max_retries=0)
    recorder = RecordingCompletions(response)
    setattr(client.chat, "completions", SimpleNamespace(create=recorder.create))
    return openrouter.OpenAIChatModel(client, "anthropic/claude-sonnet-5.5", base_url), recorder


@pytest.mark.parametrize(
    "url, expected",
    [
        (OPENROUTER, True),
        ("https://OpenRouter.ai/api/v1", True),
        ("https://api.openai.com/v1", False),
        ("http://localhost:11434/v1", False),
        ("https://evil.example/openrouter.ai", False),
        (None, False),
    ],
)
def test_is_openrouter_matches_the_host_only(url, expected):
    assert openrouter.is_openrouter(url) is expected


def test_request_extras_are_the_agreed_routing_for_openrouter_only():
    assert openrouter.request_extras(OPENROUTER) == {
        "models": ["openai/gpt-6.1-terra"],
        "provider": {
            "order": ["anthropic", "google-vertex"],
            "allow_fallbacks": True,
            "require_parameters": True,
            "data_collection": "deny",
        },
        "usage": {"include": True},
    }
    assert openrouter.request_extras(None) is None
    assert openrouter.request_extras("https://api.openai.com/v1") is None


def test_cached_system_message_marks_the_text_part_ephemeral():
    message = openrouter.cached_system_message("be careful")
    assert message == {
        "role": "system",
        "content": [{"type": "text", "text": "be careful", "cache_control": {"type": "ephemeral"}}],
    }


def test_request_carries_model_tools_and_the_openrouter_extras():
    model, recorder = _model(_completion(content="hi"))
    tools = chat_tools()
    messages = [{"role": "system", "content": "sys"}, {"role": "user", "content": "go"}]

    model.complete(messages, tools)

    (request,) = recorder.requests
    assert request["model"] == "anthropic/claude-sonnet-5.5"
    assert request["tools"] == tools
    assert request["tool_choice"] == "auto"
    assert request["extra_body"] == openrouter.request_extras(OPENROUTER)


def test_openrouter_requests_cap_the_turn_with_max_tokens():
    # Without a cap OpenRouter prices the request at the model's full output limit, and a small balance
    # then rejects the requested model and silently serves the cheaper fallback (bug #465).
    assert openrouter.MAX_TOKENS_PER_TURN == 8000
    model, recorder = _model(_completion(content="hi"))
    model.complete([{"role": "user", "content": "go"}], chat_tools())
    assert recorder.requests[0]["max_tokens"] == openrouter.MAX_TOKENS_PER_TURN
    assert "max_completion_tokens" not in recorder.requests[0]


@pytest.mark.parametrize("base_url", [None, "https://api.openai.com/v1"])
def test_other_endpoints_cap_the_turn_with_max_completion_tokens(base_url):
    # OpenAI's own API rejects max_tokens for its reasoning models and accepts max_completion_tokens for all.
    model, recorder = _model(_completion(content="hi"), base_url=base_url)
    model.complete([{"role": "user", "content": "go"}], chat_tools())
    assert recorder.requests[0]["max_completion_tokens"] == openrouter.MAX_TOKENS_PER_TURN
    assert "max_tokens" not in recorder.requests[0]


def test_request_without_openrouter_has_no_extra_body():
    model, recorder = _model(_completion(content="hi"), base_url=None)
    model.complete([{"role": "user", "content": "go"}], chat_tools())
    assert recorder.requests[0]["extra_body"] is None


def test_first_system_message_is_sent_with_the_cache_breakpoint():
    model, recorder = _model(_completion(content="hi"))
    model.complete([{"role": "system", "content": "sys"}, {"role": "user", "content": "go"}], chat_tools())

    sent = recorder.requests[0]["messages"]
    assert sent[0] == openrouter.cached_system_message("sys")
    assert sent[1] == {"role": "user", "content": "go"}


def test_reply_maps_tool_calls_and_usage_with_cost():
    usage = {
        "prompt_tokens": 1200,
        "completion_tokens": 80,
        "total_tokens": 1280,
        "prompt_tokens_details": {"cached_tokens": 1000},
        "cost": 0.0421,
    }
    response = _completion(
        tool_calls=[
            _tool_call("c1", "pages", "{}"),
            _tool_call("c2", "text", json.dumps({"page": 3})),
        ],
        usage=usage,
    )
    model, _ = _model(response)

    reply = model.complete([{"role": "user", "content": "go"}], chat_tools())

    assert reply == ModelReply(
        content=None,
        tool_calls=(ToolCall("c1", "pages", "{}"), ToolCall("c2", "text", '{"page": 3}')),
        prompt_tokens=1200,
        completion_tokens=80,
        cached_tokens=1000,
        cost=0.0421,
        model="anthropic/claude-sonnet-5.5",
    )


def test_reply_without_usage_details_defaults_to_zero_and_no_cost():
    response = _completion(
        content="thinking",
        usage={"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
    )
    model, _ = _model(response)

    reply = model.complete([{"role": "user", "content": "go"}], chat_tools())

    assert reply.content == "thinking"
    assert reply.tool_calls == ()
    assert (reply.prompt_tokens, reply.completion_tokens, reply.cached_tokens, reply.cost) == (5, 2, 0, None)


def test_reply_with_no_usage_at_all_is_zero_tokens():
    model, _ = _model(_completion(content="x", usage=None))
    reply = model.complete([{"role": "user", "content": "go"}], chat_tools())
    assert (reply.prompt_tokens, reply.completion_tokens, reply.cost) == (0, 0, None)


def test_system_message_stays_plain_text_off_openrouter():
    model, recorder = _model(_completion(content="hi"), base_url="https://api.openai.com/v1")
    model.complete([{"role": "system", "content": "sys"}, {"role": "user", "content": "go"}], chat_tools())

    assert recorder.requests[0]["messages"][0] == {"role": "system", "content": "sys"}
    assert "cache_control" not in json.dumps(recorder.requests[0]["messages"])


def test_system_message_stays_plain_text_with_no_base_url():
    model, recorder = _model(_completion(content="hi"), base_url=None)
    model.complete([{"role": "system", "content": "sys"}], chat_tools())
    assert recorder.requests[0]["messages"][0] == {"role": "system", "content": "sys"}
