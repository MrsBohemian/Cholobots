# ABOUTME: Command line for manualparse: python -m tools.manualparse <command> <pdf> [options], JSON on stdout.
# ABOUTME: Errors are one line on stderr and exit code 2; the tool is synchronous and never touches the bot.
from __future__ import annotations

import argparse
import dataclasses
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from tools.manualparse import readers
from tools.manualparse.document import PageOutOfRange, PdfDocument

EXIT_USAGE = 2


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
    return parser


def _emit(value: object) -> None:
    json.dump(value, sys.stdout, ensure_ascii=False, indent=2)
    sys.stdout.write("\n")


def _run(args: argparse.Namespace) -> None:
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


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        _run(args)
    except (PageOutOfRange, OSError, ValueError) as error:
        print(f"manualparse: {error}", file=sys.stderr)
        return EXIT_USAGE
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
