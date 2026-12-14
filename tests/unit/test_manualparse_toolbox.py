# ABOUTME: Tests the manualparse tool registry: schemas for the seven tools, dispatch, error results and the page cache.
# ABOUTME: Uses a synthetic PDF and a counting Document stub; no model and no manufacturer PDF.
import json

import pytest

from tests.unit.manualparse_pdf import TextRun, build_pdf
from tools.manualparse.document import PdfDocument, Table, Word
from tools.manualparse.draft import Draft
from tools.manualparse.toolbox import TOOL_SPECS, PageStore, StoreMismatch, Toolbox, chat_tools

TOOL_NAMES = ["pages", "text", "words", "tables", "render", "check", "submit"]


class CountingDocument:
    """Delegates to a real document and counts reads of page content."""

    def __init__(self, inner: PdfDocument) -> None:
        self.inner = inner
        self.page_count = inner.page_count
        self.sha256 = inner.sha256
        self.reads = 0

    def page_words(self, n: int) -> list[Word]:
        self.reads += 1
        return self.inner.page_words(n)

    def page_raw_text(self, n: int) -> str:
        self.reads += 1
        return self.inner.page_raw_text(n)

    def page_tables(self, n: int) -> list[Table]:
        self.reads += 1
        return self.inner.page_tables(n)

    def page_image_count(self, n: int) -> int:
        self.reads += 1
        return self.inner.page_image_count(n)

    def page_size(self, n: int) -> tuple[float, float]:
        self.reads += 1
        return self.inner.page_size(n)


@pytest.fixture
def pdf_path(tmp_path):
    path = tmp_path / "synthetic.pdf"
    path.write_bytes(build_pdf([[TextRun(72, 700, "Parts"), TextRun(72, 680, "11956")], [TextRun(72, 700, "Step 1")]]))
    return path


@pytest.fixture
def doc(pdf_path):
    with PdfDocument(pdf_path) as inner:
        yield CountingDocument(inner)


@pytest.fixture
def box(doc, pdf_path, tmp_path):
    return Toolbox(doc, pdf_path, PageStore(tmp_path / "out", doc.sha256))


def test_chat_tools_names_exactly_the_seven_tools():
    tools = chat_tools()
    assert [t["function"]["name"] for t in tools] == TOOL_NAMES
    assert [spec.name for spec in TOOL_SPECS] == TOOL_NAMES
    for tool in tools:
        assert tool["type"] == "function"
        assert tool["function"]["description"]
        parameters = tool["function"]["parameters"]
        assert parameters["type"] == "object"


@pytest.mark.parametrize("name", ["check", "submit"])
def test_draft_tools_schema_carries_the_draft_steps(name):
    tool = next(t for t in chat_tools() if t["function"]["name"] == name)
    schema = json.dumps(tool["function"]["parameters"])
    assert '"steps"' in schema
    assert '"draft"' in schema


def test_descriptions_are_generic_and_explain_the_gate():
    by_name = {t["function"]["name"]: t["function"]["description"] for t in chat_tools()}
    assert "check" in by_name["submit"]
    assert "text" in by_name["render"].lower()
    assert "arrow" not in " ".join(by_name.values()).lower()


@pytest.mark.parametrize(
    "name, raw",
    [
        ("text", '{"page": "seven"}'),
        ("text", '{"page": 1, "extra": 1}'),
        ("text", "not json"),
        ("render", '{"page": 1, "crop": [1, 2, 3]}'),
        ("check", '{"draft": {"steps": 3}}'),
    ],
)
def test_invalid_arguments_give_an_error_result(box, name, raw):
    result = box.call(name, raw)
    assert result.text.startswith("error:")
    assert result.image_png is None


def test_unknown_tool_and_submit_are_errors(box):
    assert box.call("nope", "{}").text.startswith("error:")
    assert box.call("submit", "{}").text.startswith("error:")


def test_page_out_of_range_is_an_error_result(box):
    assert box.call("text", '{"page": 9}').text.startswith("error:")


def test_pages_text_words_tables_return_json(box):
    pages = json.loads(box.call("pages", "").text)
    assert pages["page_count"] == 2
    text = json.loads(box.call("text", '{"page": 1}').text)
    assert "11956" in text["text"]
    words = json.loads(box.call("words", '{"page": 1}').text)
    assert {w["text"] for w in words} >= {"Parts", "11956"}
    assert json.loads(box.call("tables", '{"page": 1}').text) == []


def test_second_text_call_does_not_touch_the_document(box, doc):
    first = box.call("text", '{"page": 1}')
    reads = doc.reads
    assert reads > 0
    second = box.call("text", '{"page": 1}')
    box.call("words", '{"page": 1}')
    box.call("tables", '{"page": 1}')
    assert second.text == first.text
    assert doc.reads == reads


def test_page_record_is_written_as_the_durable_store(box, tmp_path):
    box.call("text", '{"page": 2}')
    record = json.loads((tmp_path / "out" / "pages" / "p002.json").read_text())
    assert record["page"] == 2
    assert "Step" in record["text"]


def test_render_returns_text_and_png_and_a_hit_returns_same_bytes(box, tmp_path):
    first = box.call("render", '{"page": 1}')
    assert first.text == "page 1 rendered, see image"
    assert first.image_png is not None
    assert first.image_png.startswith(b"\x89PNG")
    assert first.image_path == tmp_path / "out" / "pages" / "p001.png"
    assert first.image_path.read_bytes() == first.image_png
    second = box.call("render", '{"page": 1}')
    assert second.image_png == first.image_png


def test_render_crop_is_a_separate_file_and_rounds_to_a_tenth(box, tmp_path):
    full = box.call("render", '{"page": 1}')
    crop = box.call("render", '{"page": 1, "crop": [0, 0, 306, 396]}')
    again = box.call("render", '{"page": 1, "crop": [0.04, 0, 306.03, 396]}')
    assert crop.image_path is not None
    assert crop.image_path.name.startswith("p001-crop-")
    assert crop.image_png != full.image_png
    assert again.image_path == crop.image_path
    assert crop.text == "page 1 rendered (crop 0,0,306,396), see image"


def test_render_cache_hit_does_not_render_again(box, monkeypatch):
    box.call("render", '{"page": 1}')

    def boom(*args, **kwargs):
        raise AssertionError("rendered again")

    monkeypatch.setattr("tools.manualparse.toolbox.render_page", boom)
    assert box.call("render", '{"page": 1}').image_png is not None


def test_render_bad_crop_is_an_error_result(box):
    assert box.call("render", '{"page": 1, "crop": [0, 0, 9999, 9999]}').text.startswith("error:")


def test_check_returns_report_json(box):
    draft = Draft.model_validate(
        {
            "manual_title": "T",
            "steps": [
                {
                    "label": "Step 1",
                    "number": 1,
                    "title": "One",
                    "task": "Step 1: One",
                    "source_pages": [2],
                    "parts": [],
                    "hardware": [],
                }
            ],
            "parts_table": {"source_pages": [1], "entries": []},
        }
    )
    result = box.call("check", json.dumps({"draft": draft.model_dump(mode="json")}))
    assert result.check_report is not None
    body = json.loads(result.text)
    assert body["passed"] is result.check_report.passed
    assert body["draft_hash"] == result.check_report.draft_hash


def test_store_refuses_a_different_pdf(tmp_path):
    PageStore(tmp_path / "out", "a" * 64)
    PageStore(tmp_path / "out", "a" * 64)
    with pytest.raises(StoreMismatch):
        PageStore(tmp_path / "out", "b" * 64)


def test_store_manifest_holds_the_pdf_hash(tmp_path):
    PageStore(tmp_path / "out", "c" * 64)
    manifest = json.loads((tmp_path / "out" / "pages" / "manifest.json").read_text())
    assert manifest["pdf_sha256"] == "c" * 64


def test_a_failing_cache_write_becomes_an_error_result(box, monkeypatch):
    def refuse(page, record):
        raise OSError("disk full")

    monkeypatch.setattr(box.store, "put_record", refuse)
    result = box.call("text", '{"page": 1}')
    assert result.text.startswith("error:") and "disk full" in result.text


def test_a_failing_page_read_becomes_an_error_result(box, doc, monkeypatch):
    def broken(n):
        raise RuntimeError("cannot parse page")

    monkeypatch.setattr(doc, "page_raw_text", broken)
    result = box.call("text", '{"page": 1}')
    assert result.text.startswith("error:") and "cannot parse page" in result.text


def test_a_corrupt_cached_record_becomes_an_error_result(box):
    box.store.record_path(1).write_text("{not json", encoding="utf-8")
    assert box.call("text", '{"page": 1}').text.startswith("error:")
