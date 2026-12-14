# ABOUTME: Turns Heaven's edited punchlist.md back into the lines she pastes into !crudoproject.
# ABOUTME: Strips list markers a doc editor may add and splits at line boundaries under Discord's message limit.
from __future__ import annotations

import re

DISCORD_LIMIT = 1900
FIRST_HEADING = "Paste into !crudoproject when it asks What is left to do?"
NEXT_HEADING = "Then open the job and choose 1. Add punch-list items"
_MARKER = re.compile(r"^(?:[-*]\s+(?:\[[ xX]\]\s+)?|\d+\.\s+)")


class ExportError(ValueError):
    """Raised when a punch list cannot be turned into paste chunks."""


def task_lines(punchlist_md: str) -> list[str]:
    lines = punchlist_md.splitlines()
    try:
        start = next(i for i, line in enumerate(lines) if line.strip() == "## Tasks") + 1
    except StopIteration:
        raise ExportError("no '## Tasks' heading found in the punch list") from None
    tasks: list[str] = []
    for line in lines[start:]:
        if line.startswith("## "):
            break
        task = _MARKER.sub("", line.strip(), count=1).strip()
        if task:
            tasks.append(task)
    return tasks


def paste_chunks(lines: list[str], limit: int = DISCORD_LIMIT) -> list[str]:
    chunks: list[str] = []
    current: list[str] = []
    size = 0
    for line in lines:
        if len(line) > limit:
            raise ExportError(f"a task line is {len(line)} characters, over the {limit} limit: {line[:60]}...")
        added = len(line) + (1 if current else 0)
        if current and size + added > limit:
            chunks.append("\n".join(current))
            current, size, added = [], 0, len(line)
        current.append(line)
        size += added
    if current:
        chunks.append("\n".join(current))
    return chunks
