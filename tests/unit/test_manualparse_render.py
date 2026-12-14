# ABOUTME: Tests the manualparse render tool and its CLI on a synthetic 612x792 pt PDF built in the test.
# ABOUTME: No manufacturer PDF is read and no rendered image is committed.
import json
import struct

import pytest

from tests.unit.manualparse_pdf import TextRun, build_pdf
from tools.manualparse.__main__ import main
from tools.manualparse.document import PageOutOfRange
from tools.manualparse.render import render_page

PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"


def png_size(data: bytes) -> tuple[int, int]:
    width, height = struct.unpack(">II", data[16:24])
    return width, height


@pytest.fixture
def pdf_path(tmp_path):
    path = tmp_path / "synthetic.pdf"
    path.write_bytes(build_pdf([[TextRun(72, 700, "Parts")], [TextRun(72, 700, "Step 1")]]))
    return path


def test_full_page_at_150_dpi_is_png_of_expected_size(pdf_path):
    data = render_page(pdf_path, 1)
    assert data.startswith(PNG_SIGNATURE)
    width, height = png_size(data)
    assert abs(width - 1275) <= 1
    assert abs(height - 1650) <= 1


def test_crop_renders_only_the_box(pdf_path):
    data = render_page(pdf_path, 1, crop=(0, 0, 306, 396))
    width, height = png_size(data)
    assert abs(width - 638) <= 1
    assert abs(height - 825) <= 1


def test_crop_uses_top_left_origin(pdf_path):
    # The text sits near the top of the page (baseline 92 pt below the top); a crop of the top strip has ink,
    # a crop of the bottom strip of the same size does not.
    from io import BytesIO

    from PIL import Image

    def ink(crop):
        image = Image.open(BytesIO(render_page(pdf_path, 1, crop=crop))).convert("L")
        return min(image.tobytes()) < 128

    assert ink((0, 60, 306, 120))
    assert not ink((0, 600, 306, 660))


def test_dpi_scales_output(pdf_path):
    width, _ = png_size(render_page(pdf_path, 1, dpi=72))
    assert abs(width - 612) <= 1


@pytest.mark.parametrize(
    "crop",
    [(100, 0, 100, 50), (200, 0, 100, 50), (0, 50, 50, 50), (0, 60, 50, 10), (-1, 0, 50, 50), (0, 0, 613, 50), (0, 0, 50, 793)],
)
def test_invalid_crop_raises_value_error(pdf_path, crop):
    with pytest.raises(ValueError):
        render_page(pdf_path, 1, crop=crop)


@pytest.mark.parametrize("page", [0, 3])
def test_out_of_range_page_raises_page_out_of_range(pdf_path, page):
    with pytest.raises(PageOutOfRange):
        render_page(pdf_path, page)


def test_cli_writes_file_and_prints_size(pdf_path, tmp_path, capsys):
    target = tmp_path / "out" / "p1.png"
    assert main(["render", str(pdf_path), "--page", "1", "--out", str(target)]) == 0
    printed = json.loads(capsys.readouterr().out)
    assert printed["page"] == 1
    assert printed["path"] == str(target)
    data = target.read_bytes()
    assert data.startswith(PNG_SIGNATURE)
    assert (printed["width_px"], printed["height_px"]) == png_size(data)


def test_cli_crop_and_dpi_options(pdf_path, tmp_path, capsys):
    target = tmp_path / "crop.png"
    code = main(["render", str(pdf_path), "--page", "2", "--crop", "0,0,306,396", "--dpi", "72", "--out", str(target)])
    assert code == 0
    printed = json.loads(capsys.readouterr().out)
    assert abs(printed["width_px"] - 306) <= 1


def test_cli_reports_bad_crop_and_page_on_stderr(pdf_path, tmp_path, capsys):
    out = str(tmp_path / "x.png")
    assert main(["render", str(pdf_path), "--page", "1", "--crop", "5,5,5,5", "--out", out]) == 2
    assert main(["render", str(pdf_path), "--page", "9", "--out", out]) == 2
    err = capsys.readouterr().err
    assert err.count("manualparse:") == 2
    with pytest.raises(SystemExit) as exited:  # argparse rejects a malformed crop itself, with its usage message
        main(["render", str(pdf_path), "--page", "1", "--crop", "a,b", "--out", out])
    assert exited.value.code == 2
    assert not (tmp_path / "x.png").exists()
