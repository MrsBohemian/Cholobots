import os

from dotenv import load_dotenv
from openai import OpenAI

from ai_settings import (
    DEFAULT_AI_MODEL as DEFAULT_AI_MODEL,
    DEFAULT_SUMMARY_REASONING_EFFORT as DEFAULT_SUMMARY_REASONING_EFFORT,
    OMIT_REASONING_EFFORT as OMIT_REASONING_EFFORT,
    REASONING_EFFORTS as REASONING_EFFORTS,
    AISettings as AISettings,
    resolve_ai_settings as resolve_ai_settings,
)

load_dotenv(override=True)

DISCORD_TOKEN: str = (os.getenv("DISCORD_TOKEN") or "").strip()
GUARDABOT_DB: str = (os.getenv("GUARDABOT_DB") or "guardabot.db").strip()

if not DISCORD_TOKEN:
    raise RuntimeError("DISCORD_TOKEN is missing. Check your .env file.")

AI_SETTINGS: AISettings = resolve_ai_settings(
    api_key=os.getenv("AI_API_KEY"),
    openai_api_key=os.getenv("OPENAI_API_KEY"),
    base_url=os.getenv("AI_BASE_URL"),
    model=os.getenv("AI_MODEL"),
    receipt_model=os.getenv("AI_RECEIPT_MODEL"),
    legacy_receipt_model=os.getenv("CRUDOBOT_RECEIPT_MODEL"),
    summary_model=os.getenv("AI_SUMMARY_MODEL"),
    summary_reasoning_effort=os.getenv("AI_SUMMARY_REASONING_EFFORT"),
)

client: OpenAI = OpenAI(api_key=AI_SETTINGS.api_key, base_url=AI_SETTINGS.base_url)
