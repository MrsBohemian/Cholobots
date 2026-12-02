# ABOUTME: Runs the bot's on_ready startup steps so one failing step cannot stop the rest.
# ABOUTME: Standard library only, so unit tests import it without config, env vars or Supabase.
import sys
import traceback
from collections.abc import Awaitable, Callable, Sequence

StartupStep = tuple[str, Callable[[], Awaitable[None]]]


async def run_startup_steps(steps: Sequence[StartupStep]) -> list[str]:
    """Awaits each step in order; logs a failing step with its traceback and carries on. Returns the failed names."""
    failed: list[str] = []
    for name, step in steps:
        try:
            await step()
        except Exception:
            print(f"[STARTUP ERROR] {name} failed; continuing with the remaining steps", file=sys.stderr, flush=True)
            traceback.print_exc()
            failed.append(name)
    return failed
