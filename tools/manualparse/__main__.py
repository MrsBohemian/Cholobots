# ABOUTME: Command line for manualparse: python -m tools.manualparse <command> <pdf> [options], JSON on stdout.
# ABOUTME: Errors are one line on stderr and exit code 2; the tool is synchronous and never touches the bot.
from __future__ import annotations

import argparse
import dataclasses
import json
import struct
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

from tools.manualparse import check as checking
from tools.manualparse import compare as comparison
from tools.manualparse import export as exporting
from tools.manualparse import readers, render
from tools.manualparse import write as writing
from tools.manualparse.agent import RunLimits, load_system_prompt, run_agent
from tools.manualparse.draft import load_draft
from tools.manualparse.document import PageOutOfRange, PdfDocument
from tools.manualparse.openrouter import OpenAIChatModel, is_openrouter
from tools.manualparse.settings import load_manual_settings
from tools.manualparse.toolbox import PageStore, StoreMismatch, Toolbox

EXIT_USAGE = 2
EXIT_CHECK_FAILED = 1


def _parse_crop(value: str) -> render.Crop:
    try:
        x0, y0, x1, y1 = (float(part) for part in value.split(","))
    except ValueError:
        raise argparse.ArgumentTypeError(f"crop must be four numbers x0,y0,x1,y1, got {value!r}") from None
    return (x0, y0, x1, y1)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m tools.manualparse", description="Read a PDF assembly manual.")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("pages", help="page count, text characters and images per page").add_argument("pdf")

    for name, help_text in (
        ("text", "the normalised text layer of one page"),
        ("words", "words with x/y positions"),
        ("tables", "pdfplumber tables"),
        ("dump", "write the per-page JSON store file"),
    ):
        command = sub.add_parser(name, help=help_text)
        command.add_argument("pdf")
        command.add_argument("--page", type=int, required=True, help="1-based PDF page")
        if name == "text":
            command.add_argument("--raw", action="store_true", help="the text layer as the PDF reader gives it")
        if name == "dump":
            command.add_argument("--out", default=".", help="directory for pNNN.json")

    compare_cmd = sub.add_parser("compare", help="score a draft against a golden draft (a report, always exit 0)")
    compare_cmd.add_argument("draft")
    compare_cmd.add_argument("golden")

    check_cmd = sub.add_parser("check", help="the draft gate: exit 0 when no rule reports an error, 1 otherwise")
    check_cmd.add_argument("pdf")
    check_cmd.add_argument("draft", help="a .json, .yaml or .yml draft")

    write_cmd = sub.add_parser("write", help="write punchlist.md and review.md from a draft")
    write_cmd.add_argument("draft", help="a .json, .yaml or .yml draft")
    write_cmd.add_argument("--out", required=True, help="directory for punchlist.md and review.md")
    write_cmd.add_argument("--template", help="file of opening steps, one per line (# comments allowed)")
    write_cmd.add_argument("--pdf", help="run check against this PDF and include the report in review.md")

    export_cmd = sub.add_parser("export", help="print the task lines to paste into !crudoproject")
    export_cmd.add_argument("punchlist", help="the punchlist.md Heaven reviewed")

    render_cmd = sub.add_parser("render", help="a page (or crop) as a PNG file")
    render_cmd.add_argument("pdf")
    render_cmd.add_argument("--page", type=int, required=True, help="1-based PDF page")
    render_cmd.add_argument("--crop", type=_parse_crop, help="x0,y0,x1,y1 in PDF points, origin top left")
    render_cmd.add_argument("--dpi", type=int, default=render.DEFAULT_DPI)
    render_cmd.add_argument("--out", required=True, help="PNG file to write")

    run_cmd = sub.add_parser(
        "run",
        help="unattended: a model drives the tools and submits a checked draft (a paid AI call)",
        description="Needs a model with tool calling and image input; set AI_MANUAL_MODEL (see .env.example).",
    )
    run_cmd.add_argument("pdf")
    run_cmd.add_argument("--out", required=True, help="output directory (draft, punchlist.md, review.md, transcript)")
    run_cmd.add_argument("--max-turns", type=int, default=RunLimits.max_turns)
    run_cmd.add_argument("--max-tokens", type=int, default=RunLimits.max_tokens, help="prompt plus completion budget")
    run_cmd.add_argument("--template", help="file of opening steps, one per line (# comments allowed)")
    return parser


def _emit(value: object) -> None:
    json.dump(value, sys.stdout, ensure_ascii=False, indent=2)
    sys.stdout.write("\n")


def _render(args: argparse.Namespace) -> None:
    data = render.render_page(args.pdf, args.page, dpi=args.dpi, crop=args.crop)
    target = Path(args.out)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(data)
    width_px, height_px = struct.unpack(">II", data[16:24])
    _emit({"page": args.page, "path": str(target), "width_px": width_px, "height_px": height_px})


def _compare(args: argparse.Namespace) -> None:
    result = comparison.compare(load_draft(Path(args.draft)), load_draft(Path(args.golden)))
    _emit({"matches": result.matches, **dataclasses.asdict(result)})


def _check(args: argparse.Namespace) -> int:
    draft = load_draft(Path(args.draft))
    with PdfDocument(args.pdf) as doc:
        report = checking.check(doc, draft)
    _emit(dataclasses.asdict(report))
    return 0 if report.passed else EXIT_CHECK_FAILED


def _write(args: argparse.Namespace) -> None:
    draft = load_draft(Path(args.draft))
    report = None
    if args.pdf:
        with PdfDocument(args.pdf) as doc:
            report = checking.check(doc, draft.ordered())
    template = Path(args.template) if args.template else writing.DEFAULT_TEMPLATE
    out = Path(args.out)
    writing.write(draft, out, template=template, report=report)
    _emit({"punchlist": str(out / "punchlist.md"), "review": str(out / "review.md")})


def _export(args: argparse.Namespace) -> None:
    chunks = exporting.paste_chunks(exporting.task_lines(Path(args.punchlist).read_text(encoding="utf-8")))
    for number, chunk in enumerate(chunks):
        print(f"--- {exporting.FIRST_HEADING if number == 0 else exporting.NEXT_HEADING} ---")
        print(chunk)


def _agent_run(args: argparse.Namespace) -> int:
    from openai import OpenAI

    settings = load_manual_settings()
    if settings.model_from_fallback:
        print(
            f"manualparse: AI_MANUAL_MODEL is not set; using AI_MODEL={settings.model}. "
            "The pilot uses anthropic/claude-sonnet-5.5",
            file=sys.stderr,
        )
    if not is_openrouter(settings.base_url):
        print(
            "manualparse: the endpoint is not OpenRouter; fallback models, provider routing, cost logging "
            "and the prompt-cache breakpoint are OpenRouter-only and were left out",
            file=sys.stderr,
        )
    out = Path(args.out)
    template = Path(args.template) if args.template else writing.DEFAULT_TEMPLATE
    client = OpenAI(api_key=settings.api_key, base_url=settings.base_url)
    model = OpenAIChatModel(client, settings.model, settings.base_url)
    with PdfDocument(args.pdf) as doc:
        toolbox = Toolbox(doc, Path(args.pdf), PageStore(out, doc.sha256))
        result = run_agent(
            model,
            toolbox,
            out,
            RunLimits(max_turns=args.max_turns, max_tokens=args.max_tokens),
            system_prompt=load_system_prompt(),
            first_message=f"Turn the manual {Path(args.pdf).name} into a punch list draft.",
            clock=lambda: datetime.now(UTC),
            template=template,
            requested_model=settings.model,
        )
    cost = "unknown" if result.cost is None else f"${result.cost:.2f}"
    print(
        f"{result.status}: {result.turns} turns, {result.tokens} tokens, cost {cost}; output in {out}"
    )
    return result.exit_code


def _run(args: argparse.Namespace) -> int:
    if args.command == "run":
        return _agent_run(args)
    if args.command == "write":
        _write(args)
        return 0
    if args.command == "export":
        _export(args)
        return 0
    if args.command == "render":
        _render(args)
        return 0
    if args.command == "check":
        return _check(args)
    if args.command == "compare":
        _compare(args)
        return 0
    with PdfDocument(args.pdf) as doc:
        if args.command == "pages":
            _emit(dataclasses.asdict(readers.pages(doc)))
        elif args.command == "text":
            body = doc.page_raw_text(args.page) if args.raw else readers.text(doc, args.page)
            _emit({"page": args.page, "text": body})
        elif args.command == "words":
            _emit([dataclasses.asdict(w) for w in readers.words(doc, args.page)])
        elif args.command == "tables":
            _emit(readers.tables(doc, args.page))
        elif args.command == "dump":
            record = readers.dump(doc, args.page)
            out = Path(args.out)
            out.mkdir(parents=True, exist_ok=True)
            target = out / f"p{args.page:03d}.json"
            target.write_text(json.dumps(dataclasses.asdict(record), ensure_ascii=False, indent=2) + "\n")
            print(target)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        return _run(args)
    except (PageOutOfRange, StoreMismatch, OSError, ValueError, RuntimeError) as error:
        print(f"manualparse: {error}", file=sys.stderr)
        return EXIT_USAGE


if __name__ == "__main__":
    raise SystemExit(main())
