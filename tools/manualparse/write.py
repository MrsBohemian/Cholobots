# ABOUTME: Turns a checked draft into punchlist.md (the file Heaven edits) and review.md (what the tool was unsure of).
# ABOUTME: Task lines are plain, one per line, the shape parse_punch_list accepts when pasted into !crudoproject.
from __future__ import annotations

from dataclasses import dataclass
from itertools import groupby
from pathlib import Path

from tools.manualparse.check import CheckReport, Finding
from tools.manualparse.draft import Draft, Step, TableEntry

DEFAULT_TEMPLATE = Path(__file__).resolve().parent / "templates" / "shed_opening.txt"
EN_DASH = "\u2013"


@dataclass(frozen=True)
class RunSummary:
    model: str
    turns: int
    prompt_tokens: int
    completion_tokens: int
    cost_usd: float | None = None
    requested_model: str | None = None
    fallback_models: tuple[str, ...] = ()
    fallback_turns: int = 0


def load_opening(template: Path) -> list[str]:
    lines = [line.strip() for line in template.read_text(encoding="utf-8").splitlines()]
    return [line for line in lines if line and not line.startswith("#")]


def format_pages(pages: list[int]) -> str:
    """`p. 7`, `pp. 18-21` for a contiguous run, `pp. 18-19, 21` otherwise (PDF page indices)."""
    ordered = sorted(set(pages))
    if not ordered:
        return ""
    runs: list[str] = []
    for _, group in groupby(enumerate(ordered), key=lambda pair: pair[1] - pair[0]):
        members = [page for _, page in group]
        runs.append(str(members[0]) if len(members) == 1 else f"{members[0]}{EN_DASH}{members[-1]}")
    return ("p. " if len(ordered) == 1 else "pp. ") + ", ".join(runs)


def task_name(step: Step) -> str:
    pages = format_pages(step.source_pages)
    name = f"{step.label}: {step.title}"
    return f"{name} ({pages})" if pages else name


def _cell(value: str) -> str:
    return value.replace("|", "\\|").replace("\n", " ").strip()


def _table(heading: str, noun: str, entries: list[TableEntry], pages: str) -> list[str]:
    lines = [f"## {heading}", "", f"| Code | {noun} | Qty | Pages |", "| --- | --- | --- | --- |"]
    lines.extend(f"| {_cell(e.code)} | {_cell(e.name)} | {e.quantity} | {pages} |" for e in entries)
    return lines


def render_punchlist(draft: Draft, opening: list[str]) -> str:
    ordered = draft.ordered()
    pages = format_pages(ordered.parts_table.source_pages).removeprefix("pp. ").removeprefix("p. ")
    entries = ordered.parts_table.entries
    lines = [
        f"# Punch list: {ordered.manual_title}",
        "",
        "Page numbers are the PDF's page numbers. Delete, rename or reorder lines under Tasks; "
        "that list is what goes onto the job.",
        "",
        "## Tasks",
        "",
        *(f"- {task}" for task in opening),
        *(f"- {task_name(step)}" for step in ordered.steps),
        "",
        *_table("Parts", "Part", [e for e in entries if e.kind == "part"], pages),
        "",
        *_table("Hardware", "Hardware", [e for e in entries if e.kind == "hardware"], pages),
    ]
    return "\n".join(lines) + "\n"


def _finding_line(finding: Finding) -> str:
    extras = []
    if finding.code and finding.code not in finding.message:
        extras.append(f"code {finding.code}")
    if finding.page is not None and str(finding.page) not in finding.message:
        extras.append(f"page {finding.page}")
    suffix = f" ({', '.join(extras)})" if extras else ""
    return f"- {finding.message}{suffix}"


def render_review(draft: Draft, report: CheckReport | None, run: RunSummary | None = None) -> str:
    lines = [f"# Review: {draft.manual_title}", ""]
    lines.append("## Checks")
    lines.append("")
    if report is None:
        lines.append("The checks were not run on this draft.")
    elif not report.findings:
        lines.append("No problems found.")
    else:
        by_rule: dict[str, list[Finding]] = {}
        for finding in report.findings:
            by_rule.setdefault(finding.rule, []).append(finding)
        for rule, findings in by_rule.items():
            lines.extend(["", f"### {rule}", ""])
            lines.extend(_finding_line(f) + ("" if f.severity == "error" else " [warning]") for f in findings)
    if draft.open_questions:
        lines.extend(["", "## Open questions", ""])
        lines.extend(f"- {question}" for question in draft.open_questions)
    if run is not None:
        lines.extend(["", "## Run", "", f"- Model: {run.model}", f"- Turns: {run.turns}"])
        if run.fallback_turns:
            answered = ", ".join(run.fallback_models)
            lines.append(
                f"- Fallback: {answered} answered {run.fallback_turns} of {run.turns} turns "
                f"instead of {run.requested_model}"
            )
        lines.append(f"- Tokens: {run.prompt_tokens} prompt, {run.completion_tokens} completion")
        if run.cost_usd is not None:
            lines.append(f"- Cost: ${run.cost_usd:.2f}")
    return "\n".join(lines) + "\n"


def write(
    draft: Draft,
    out_dir: Path,
    *,
    template: Path = DEFAULT_TEMPLATE,
    report: CheckReport | None = None,
    run: RunSummary | None = None,
) -> None:
    ordered = draft.ordered()
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "punchlist.md").write_text(render_punchlist(ordered, load_opening(template)), encoding="utf-8")
    (out_dir / "review.md").write_text(render_review(ordered, report, run), encoding="utf-8")
