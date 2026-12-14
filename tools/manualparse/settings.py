# ABOUTME: Reads the AI settings manualparse run needs (key, base URL, AI_MANUAL_MODEL) without importing config.
# ABOUTME: .env is loaded inside load_manual_settings only, with the same override=True as config.py.
from __future__ import annotations

import os
from dataclasses import dataclass

import ai_settings


@dataclass(frozen=True)
class ManualSettings:
    api_key: str
    base_url: str | None
    model: str
    model_from_fallback: bool


def manual_settings(
    *,
    api_key: str | None,
    openai_api_key: str | None,
    base_url: str | None,
    model: str | None,
    manual_model: str | None,
) -> ManualSettings:
    shared = ai_settings.resolve_ai_settings(
        api_key=api_key,
        openai_api_key=openai_api_key,
        base_url=base_url,
        model=model,
        receipt_model=None,
        legacy_receipt_model=None,
        summary_model=None,
        summary_reasoning_effort=None,
    )
    return ManualSettings(
        api_key=shared.api_key,
        base_url=shared.base_url,
        model=ai_settings.resolve_manual_model(manual_model=manual_model, model=model),
        model_from_fallback=not (manual_model or "").strip(),
    )


def load_manual_settings() -> ManualSettings:
    from dotenv import load_dotenv

    load_dotenv(override=True)
    return manual_settings(
        api_key=os.getenv("AI_API_KEY"),
        openai_api_key=os.getenv("OPENAI_API_KEY"),
        base_url=os.getenv("AI_BASE_URL"),
        model=os.getenv("AI_MODEL"),
        manual_model=os.getenv("AI_MANUAL_MODEL"),
    )
