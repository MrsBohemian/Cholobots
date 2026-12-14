# ABOUTME: The deterministic draft gate: every code a draft names must be printed on a page it cites, and counts must add up.
# ABOUTME: Generic rules over Draft and Document values; no per-brand logic, so the agent cannot get an invented code past it.
from __future__ import annotations

import string
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Literal, Protocol

from tools.manualparse import readers
from tools.manualparse.document import Document
from tools.manualparse.draft import Draft, PartUse, Step

Severity = Literal["error", "warning"]


class _Add(Protocol):
    def __call__(
        self,
        rule: str,
        severity: Severity,
        message: str,
        *,
        step: str | None = None,
        code: str | None = None,
        page: int | None = None,
    ) -> None: ...


@dataclass(frozen=True)
class Finding:
    rule: str
    severity: Severity
    message: str
    step: str | None = None
    code: str | None = None
    page: int | None = None


@dataclass(frozen=True)
class CheckReport:
    passed: bool
    draft_hash: str
    findings: list[Finding] = field(default_factory=list)


class _PageTokens:
    """Casefolded whole tokens of each page's normalised text, read once per page."""

    def __init__(self, doc: Document) -> None:
        self._doc = doc
        self._cache: dict[int, set[str]] = {}

    def tokens(self, page: int) -> set[str]:
        if page not in self._cache:
            self._cache[page] = {
                token.casefold()
                for word in readers.words(self._doc, page)
                if (token := word.text.strip(string.punctuation + string.whitespace))
            }
        return self._cache[page]

    def has(self, code: str, pages: list[int]) -> bool:
        wanted = code.casefold()
        return any(wanted in self.tokens(page) for page in pages)


def _valid_pages(doc: Document, pages: list[int]) -> list[int]:
    return [page for page in pages if 1 <= page <= doc.page_count]


def check(doc: Document, draft: Draft) -> CheckReport:
    findings: list[Finding] = []
    tokens = _PageTokens(doc)
    table_codes = {entry.code for entry in draft.parts_table.entries}

    def add(
        rule: str,
        severity: Severity,
        message: str,
        *,
        step: str | None = None,
        code: str | None = None,
        page: int | None = None,
    ) -> None:
        findings.append(Finding(rule=rule, severity=severity, message=message, step=step, code=code, page=page))

    for page in draft.parts_table.source_pages:
        if not 1 <= page <= doc.page_count:
            add("page_out_of_range", "error", f"parts table cites page {page}; the document has {doc.page_count}", page=page)
    table_pages = _valid_pages(doc, draft.parts_table.source_pages)
    for entry in draft.parts_table.entries:
        if not tokens.has(entry.code, table_pages):
            add(
                "code_not_on_page",
                "error",
                f"table code {entry.code} is not printed on parts table pages {draft.parts_table.source_pages}",
                code=entry.code,
            )

    cited = set(table_pages)
    for step in draft.steps:
        cited.update(_check_step(doc, step, tokens, table_codes, add))

    _check_quantities(draft, add)

    for page in range(1, doc.page_count + 1):
        if page not in cited and len(readers.text(doc, page)) > 0:
            add("page_not_covered", "warning", f"page {page} has text but no step or table cites it", page=page)

    _check_step_numbers(draft.steps, add)

    return CheckReport(
        passed=not any(f.severity == "error" for f in findings),
        draft_hash=draft.canonical_hash(),
        findings=findings,
    )


def _check_step(doc: Document, step: Step, tokens: _PageTokens, table_codes: set[str], add: _Add) -> list[int]:
    if not step.source_pages:
        add("step_without_page", "error", f"{step.label} cites no page", step=step.label)
    for page in step.source_pages:
        if not 1 <= page <= doc.page_count:
            add(
                "page_out_of_range",
                "error",
                f"{step.label} cites page {page}; the document has {doc.page_count}",
                step=step.label,
                page=page,
            )
    pages = _valid_pages(doc, step.source_pages)
    used: list[PartUse] = [*step.parts, *step.hardware]
    for use in used:
        if not tokens.has(use.code, pages):
            add(
                "code_not_on_page",
                "error",
                f"{step.label}: {use.code} is not printed on cited pages {step.source_pages}",
                step=step.label,
                code=use.code,
            )
        if use.code not in table_codes:
            add(
                "part_not_in_table",
                "error",
                f"{step.label}: {use.code} is not in the parts table",
                step=step.label,
                code=use.code,
            )
    for use in step.parts:
        if use.quantity is None:
            add(
                "quantity_missing",
                "warning",
                f"{step.label}: no quantity for part {use.code}, so its total cannot be checked",
                step=step.label,
                code=use.code,
            )
    return pages


def _check_quantities(draft: Draft, add: _Add) -> None:
    uses: dict[str, list[int | None]] = defaultdict(list)
    for step in draft.steps:
        for use in step.parts:
            uses[use.code].append(use.quantity)
    for entry in draft.parts_table.entries:
        if entry.kind != "part":
            continue
        quantities = uses.get(entry.code)
        if not quantities or any(q is None for q in quantities):
            continue
        total = sum(q for q in quantities if q is not None)
        if total != entry.quantity:
            add(
                "quantity_mismatch",
                "error",
                f"part {entry.code}: steps use {total} but the parts table lists {entry.quantity}",
                code=entry.code,
            )


def _check_step_numbers(steps: list[Step], add: _Add) -> None:
    numbers = sorted(step.number for step in steps if step.number is not None)
    for previous, current in zip(numbers, numbers[1:]):
        if current == previous:
            add("step_number_gap", "warning", f"step number {current} appears more than once")
        elif current != previous + 1:
            add("step_number_gap", "warning", f"step numbers jump from {previous} to {current}")
