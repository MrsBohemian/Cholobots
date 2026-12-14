# ABOUTME: Scores a draft against a hand-made golden draft: steps and page ranges, then parts and hardware with quantities.
# ABOUTME: Pure function over Draft values; it only reports, so a mismatch is data and never an error.
from __future__ import annotations

from dataclasses import dataclass, field

from tools.manualparse.draft import Draft, Step, TableEntry


@dataclass(frozen=True)
class StepDifference:
    step: str
    expected_label: str
    got_label: str
    expected_pages: list[int]
    got_pages: list[int]


@dataclass(frozen=True)
class EntryRef:
    kind: str
    code: str
    quantity: int


@dataclass(frozen=True)
class QuantityDifference:
    kind: str
    code: str
    expected: int
    got: int


@dataclass(frozen=True)
class Comparison:
    steps_expected: int
    steps_got: int
    missing_steps: list[str] = field(default_factory=list)
    extra_steps: list[str] = field(default_factory=list)
    step_differences: list[StepDifference] = field(default_factory=list)
    missing_entries: list[EntryRef] = field(default_factory=list)
    extra_entries: list[EntryRef] = field(default_factory=list)
    quantity_differences: list[QuantityDifference] = field(default_factory=list)

    @property
    def matches(self) -> bool:
        return not (
            self.steps_expected != self.steps_got
            or self.missing_steps
            or self.extra_steps
            or self.step_differences
            or self.missing_entries
            or self.extra_entries
            or self.quantity_differences
        )


def _normal_label(label: str) -> str:
    return " ".join(label.casefold().split())


def _step_key(step: Step) -> str:
    return str(step.number) if step.number is not None else step.label


def _steps_by_key(steps: list[Step]) -> dict[str, Step]:
    return {_step_key(step): step for step in steps}


def _entries_by_key(entries: list[TableEntry]) -> dict[tuple[str, str], TableEntry]:
    return {(entry.kind, entry.code): entry for entry in entries}


def compare(draft: Draft, golden: Draft) -> Comparison:
    """What the draft got wrong relative to the golden; steps match by number (by label when a step has none)."""
    got_steps = _steps_by_key(draft.ordered().steps)
    expected_steps = _steps_by_key(golden.ordered().steps)

    differences: list[StepDifference] = []
    for key, expected in expected_steps.items():
        got = got_steps.get(key)
        if got is None:
            continue
        pages_differ = sorted(set(got.source_pages)) != sorted(set(expected.source_pages))
        if pages_differ or _normal_label(got.label) != _normal_label(expected.label):
            differences.append(
                StepDifference(
                    step=key,
                    expected_label=expected.label,
                    got_label=got.label,
                    expected_pages=sorted(set(expected.source_pages)),
                    got_pages=sorted(set(got.source_pages)),
                )
            )

    got_entries = _entries_by_key(draft.parts_table.entries)
    expected_entries = _entries_by_key(golden.parts_table.entries)
    return Comparison(
        steps_expected=len(golden.steps),
        steps_got=len(draft.steps),
        missing_steps=[key for key in expected_steps if key not in got_steps],
        extra_steps=[key for key in got_steps if key not in expected_steps],
        step_differences=differences,
        missing_entries=[
            EntryRef(kind=kind, code=code, quantity=entry.quantity)
            for (kind, code), entry in expected_entries.items()
            if (kind, code) not in got_entries
        ],
        extra_entries=[
            EntryRef(kind=kind, code=code, quantity=entry.quantity)
            for (kind, code), entry in got_entries.items()
            if (kind, code) not in expected_entries
        ],
        quantity_differences=[
            QuantityDifference(kind=kind, code=code, expected=expected.quantity, got=got_entries[(kind, code)].quantity)
            for (kind, code), expected in expected_entries.items()
            if (kind, code) in got_entries and got_entries[(kind, code)].quantity != expected.quantity
        ],
    )
