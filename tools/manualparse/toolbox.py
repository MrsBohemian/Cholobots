# ABOUTME: The tool registry the agent loop uses: argument models, Chat Completions tool schemas, dispatch and the page cache.
# ABOUTME: The page cache is also the durable per-page store: pNNN.json records and PNG renders under <out>/pages/.
from __future__ import annotations

import dataclasses
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from openai.types.chat import ChatCompletionFunctionToolParam
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from tools.manualparse import check as checking
from tools.manualparse import readers
from tools.manualparse.document import Document, PageOutOfRange, check_page
from tools.manualparse.draft import Draft
from tools.manualparse.render import Crop, render_page

ToolName = Literal["pages", "text", "words", "tables", "render", "check", "submit"]


class StoreMismatch(RuntimeError):
    """Raised when an output directory already holds pages of a different PDF."""


class _Args(BaseModel):
    model_config = ConfigDict(extra="forbid")


class PagesArgs(_Args):
    pass


class PageArgs(_Args):
    page: int = Field(description="1-based PDF page index, as a PDF viewer numbers pages (not the printed page code).")


class RenderArgs(PageArgs):
    crop: list[float] | None = Field(
        default=None,
        min_length=4,
        max_length=4,
        description="Optional [x0, top, x1, bottom] box in PDF points with a top-left origin, as the words tool reports.",
    )


class CheckArgs(_Args):
    draft: Draft


class SubmitArgs(_Args):
    draft: Draft


@dataclass(frozen=True)
class ToolSpec:
    name: ToolName
    description: str
    args_model: type[_Args]


TOOL_SPECS: list[ToolSpec] = [
    ToolSpec(
        "pages",
        "List the page count, the characters of text and the number of images on each page, and the pages "
        "that have no text layer. Call this first.",
        PagesArgs,
    ),
    ToolSpec(
        "text",
        "Return the text layer of one page, with part numbers split by kerning rejoined. Read the text of a "
        "page before anything else: it carries exact part numbers and quantities.",
        PageArgs,
    ),
    ToolSpec(
        "words",
        "Return every word of one page with x/y positions in PDF points, to pair part codes with quantities "
        "that sit beside or below them.",
        PageArgs,
    ),
    ToolSpec("tables", "Return the ruled tables pdfplumber finds on one page, as rows of cells.", PageArgs),
    ToolSpec(
        "render",
        "Render one page, or a crop of it, to an image you can look at. Use it only where the text runs out: "
        "part names that exist only in a drawing, orientation, or several codes sharing one quantity.",
        RenderArgs,
    ),
    ToolSpec(
        "check",
        "Run the deterministic checks on a complete draft: part numbers printed on a cited page, per-step "
        "quantities against the parts table, every step citing a page, page coverage and step-number gaps. "
        "Fix every error and call it again.",
        CheckArgs,
    ),
    ToolSpec(
        "submit",
        "Hand in the finished draft. It is refused until check has run on exactly this draft and passed; any "
        "change to the draft after check means running check again.",
        SubmitArgs,
    ),
]


def chat_tools() -> list[ChatCompletionFunctionToolParam]:
    return [
        {
            "type": "function",
            "function": {
                "name": spec.name,
                "description": spec.description,
                "parameters": spec.args_model.model_json_schema(),
            },
        }
        for spec in TOOL_SPECS
    ]


@dataclass(frozen=True)
class ToolResult:
    text: str
    image_png: bytes | None = None
    image_path: Path | None = None
    check_report: checking.CheckReport | None = None


def _error(message: str) -> ToolResult:
    return ToolResult(text=f"error: {message}")


def _crop_key(crop: list[float]) -> tuple[float, float, float, float]:
    x0, top, x1, bottom = (round(value, 1) for value in crop)
    return (x0, top, x1, bottom)


def _crop_label(crop: tuple[float, float, float, float]) -> str:
    return ",".join(f"{value:g}" for value in crop)


class PageStore:
    """Per-page records and renders for one PDF, keyed by the PDF's hash so a rerun is cheap."""

    def __init__(self, out_dir: Path, pdf_sha256: str) -> None:
        self.directory = Path(out_dir) / "pages"
        self.directory.mkdir(parents=True, exist_ok=True)
        manifest = self.directory / "manifest.json"
        if manifest.exists():
            recorded = json.loads(manifest.read_text(encoding="utf-8")).get("pdf_sha256")
            if recorded != pdf_sha256:
                raise StoreMismatch(
                    f"{self.directory} holds pages of a different PDF ({recorded}); use a new --out directory"
                )
        else:
            manifest.write_text(json.dumps({"pdf_sha256": pdf_sha256}, indent=2) + "\n", encoding="utf-8")

    def record_path(self, page: int) -> Path:
        return self.directory / f"p{page:03d}.json"

    def get_record(self, page: int) -> dict[str, object] | None:
        path = self.record_path(page)
        if not path.exists():
            return None
        record = json.loads(path.read_text(encoding="utf-8"))
        return record if isinstance(record, dict) else None

    def put_record(self, page: int, record: dict[str, object]) -> None:
        self.record_path(page).write_text(json.dumps(record, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    def image_path(self, page: int, crop: tuple[float, float, float, float] | None) -> Path:
        if crop is None:
            return self.directory / f"p{page:03d}.png"
        digest = hashlib.sha256(_crop_label(crop).encode("utf-8")).hexdigest()[:8]
        return self.directory / f"p{page:03d}-crop-{digest}.png"


class Toolbox:
    def __init__(self, doc: Document, pdf_path: Path, store: PageStore) -> None:
        self.doc = doc
        self.pdf_path = pdf_path
        self.store = store

    def call(self, name: str, raw_args: str) -> ToolResult:
        spec = next((s for s in TOOL_SPECS if s.name == name), None)
        if spec is None:
            return _error(f"unknown tool {name!r}; the tools are {', '.join(s.name for s in TOOL_SPECS)}")
        if spec.name == "submit":
            return _error("submit is handled by the run loop, not dispatched as a tool call here")
        try:
            args = spec.args_model.model_validate_json(raw_args.strip() or "{}")
            return self._dispatch(spec.name, args)
        except ValidationError as exc:
            return _error(f"invalid arguments for {name}: {exc}")
        except (PageOutOfRange, ValueError) as exc:
            return _error(str(exc))
        except Exception as exc:  # a failed page read or cache write must reach the model, never end the run
            return _error(f"{name} failed: {type(exc).__name__}: {exc}; try again or use another tool")

    def _dispatch(self, name: ToolName, args: _Args) -> ToolResult:
        if isinstance(args, RenderArgs):
            return self._render(args)
        if isinstance(args, PageArgs):
            record = self._record(args.page)
            if name == "text":
                return ToolResult(text=json.dumps({"page": args.page, "text": record["text"]}))
            return ToolResult(text=json.dumps(record["words" if name == "words" else "tables"]))
        if isinstance(args, CheckArgs):
            report = checking.check(self.doc, args.draft)
            return ToolResult(text=json.dumps(dataclasses.asdict(report)), check_report=report)
        return ToolResult(text=json.dumps(dataclasses.asdict(readers.pages(self.doc))))

    def _record(self, page: int) -> dict[str, object]:
        check_page(page, self.doc.page_count)
        record = self.store.get_record(page)
        if record is None:
            record = dataclasses.asdict(readers.dump(self.doc, page))
            self.store.put_record(page, record)
        return record

    def _render(self, args: RenderArgs) -> ToolResult:
        check_page(args.page, self.doc.page_count)
        crop = _crop_key(args.crop) if args.crop is not None else None
        path = self.store.image_path(args.page, crop)
        if path.exists():
            data = path.read_bytes()
        else:
            box: Crop | None = crop
            data = render_page(self.pdf_path, args.page, crop=box)
            path.write_bytes(data)
        what = f"page {args.page} rendered" + (f" (crop {_crop_label(crop)})" if crop else "")
        return ToolResult(text=f"{what}, see image", image_png=data, image_path=path)
