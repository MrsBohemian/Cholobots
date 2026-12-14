# ABOUTME: Pure AI provider settings: the AISettings record and resolve_ai_settings, with no env reads or clients.
# ABOUTME: config.py re-exports these; tools/manualparse imports this module without loading .env or Discord config.
from dataclasses import dataclass

from openai.types.shared import ReasoningEffort

DEFAULT_AI_MODEL = "gpt-5-mini"
OMIT_REASONING_EFFORT = "omit"

# Maps each accepted spelling to the SDK literal, so no cast is needed.
REASONING_EFFORTS: dict[str, ReasoningEffort] = {
    "none": "none",
    "minimal": "minimal",
    "low": "low",
    "medium": "medium",
    "high": "high",
    "xhigh": "xhigh",
    "max": "max",
}
DEFAULT_SUMMARY_REASONING_EFFORT: ReasoningEffort = "low"


@dataclass(frozen=True)
class AISettings:
    api_key: str
    base_url: str | None
    receipt_model: str
    summary_model: str
    # None means the parameter is left out of the request.
    summary_reasoning_effort: ReasoningEffort


def _clean(value: str | None) -> str:
    return (value or "").strip()


def resolve_ai_settings(
    *,
    api_key: str | None,
    openai_api_key: str | None,
    base_url: str | None,
    model: str | None,
    receipt_model: str | None,
    legacy_receipt_model: str | None,
    summary_model: str | None,
    summary_reasoning_effort: str | None,
) -> AISettings:
    key = _clean(api_key) or _clean(openai_api_key)
    if not key:
        raise RuntimeError("AI_API_KEY (or OPENAI_API_KEY) is missing. Check your .env file.")

    default_model = _clean(model) or DEFAULT_AI_MODEL

    effort_name = _clean(summary_reasoning_effort).lower()
    if not effort_name:
        effort: ReasoningEffort = DEFAULT_SUMMARY_REASONING_EFFORT
    elif effort_name == OMIT_REASONING_EFFORT:
        effort = None
    elif effort_name in REASONING_EFFORTS:
        effort = REASONING_EFFORTS[effort_name]
    else:
        allowed = ", ".join([*REASONING_EFFORTS, OMIT_REASONING_EFFORT])
        raise RuntimeError(
            f"AI_SUMMARY_REASONING_EFFORT={effort_name!r} is not one of: {allowed}."
        )

    return AISettings(
        api_key=key,
        base_url=_clean(base_url) or None,
        receipt_model=_clean(receipt_model) or _clean(legacy_receipt_model) or default_model,
        summary_model=_clean(summary_model) or default_model,
        summary_reasoning_effort=effort,
    )


def resolve_manual_model(*, manual_model: str | None, model: str | None) -> str:
    return _clean(manual_model) or _clean(model) or DEFAULT_AI_MODEL
