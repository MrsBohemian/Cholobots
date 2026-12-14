# ABOUTME: Generic text-layer repairs: rejoins part numbers a PDF kerned into separate digit groups, and rebuilds lines.
# ABOUTME: Pure functions over Word values; no per-brand rules and no knowledge of what a part number looks like.
from __future__ import annotations

import re
from collections.abc import Sequence

from tools.manualparse.document import Word

SAME_LINE_TOLERANCE = 1.0
MAX_GAP_IN_LINE_HEIGHTS = 0.6
# The last piece of a code may carry a one or two letter variant mark (66183L, 66183R).
_TAIL_PIECE = re.compile(r"[0-9]+[A-Za-z]{0,2}")


def _same_line(a: Word, b: Word) -> bool:
    return abs(a.top - b.top) <= SAME_LINE_TOLERANCE


def _should_merge(a: Word, b: Word) -> bool:
    if not (a.text.isdigit() and _TAIL_PIECE.fullmatch(b.text) and _same_line(a, b)):
        return False
    gap = b.x0 - a.x1
    height = max(a.bottom - a.top, b.bottom - b.top)
    return -height <= gap < MAX_GAP_IN_LINE_HEIGHTS * height


def _merge(a: Word, b: Word) -> Word:
    return Word(
        text=a.text + b.text,
        x0=min(a.x0, b.x0),
        x1=max(a.x1, b.x1),
        top=min(a.top, b.top),
        bottom=max(a.bottom, b.bottom),
    )


def _lines(words: Sequence[Word]) -> list[list[Word]]:
    lines: list[list[Word]] = []
    for word in sorted(words, key=lambda w: (w.top, w.x0)):
        if lines and _same_line(lines[-1][0], word):
            lines[-1].append(word)
        else:
            lines.append([word])
    for line in lines:
        line.sort(key=lambda w: w.x0)
    return lines


def join_kerned_digits(words: Sequence[Word]) -> list[Word]:
    """Merges an all-digit word with the digit word after it (which may end in a variant letter) when the gap is under about one digit width."""
    merged: list[Word] = []
    for line in _lines(words):
        current = line[0]
        for word in line[1:]:
            if _should_merge(current, word):
                current = _merge(current, word)
            else:
                merged.append(current)
                current = word
        merged.append(current)
    return merged


def words_to_text(words: Sequence[Word]) -> str:
    """Groups words into lines by vertical position and joins them with single spaces, top to bottom."""
    return "\n".join(" ".join(w.text for w in line) for line in _lines(words))
