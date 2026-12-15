# ABOUTME: Static regression checks for the phone dashboards in mobile/ (bug #19).
# ABOUTME: Reads the HTML as text; the pages have no JS test harness, so these pin the fixed shapes.

import re
from pathlib import Path

import pytest

MOBILE = Path(__file__).resolve().parents[2] / "mobile"
PAGES = sorted(MOBILE.glob("*.html"))
SUPABASE_JS_PIN = "https://cdn.jsdelivr.net/npm/@supabase/supabase-js@2.120.0/dist/umd/supabase.js"


def _text(name):
    return (MOBILE / name).read_text(encoding="utf-8")


def _function_body(source, name):
    """The text of `function name(...) { ... }`, matched by brace depth."""
    start = source.index(f"function {name}(")
    open_at = source.index("{", start)
    depth = 0
    for i in range(open_at, len(source)):
        if source[i] == "{":
            depth += 1
        elif source[i] == "}":
            depth -= 1
            if depth == 0:
                return source[open_at:i + 1]
    raise AssertionError(f"unbalanced braces in {name}")


def test_money_page_does_not_load_a_plan_for_a_missing_week():
    body = _function_body(_text("money.html"), "loadFinancialEngine")
    call = body.index("loadImportantPlan(data)")
    assert re.search(r"if\s*\(\s*data\s*\)", body[:call]), "loadImportantPlan(null) crashes when the week has no plan"


def test_money_page_refresh_catches_errors():
    source = _text("money.html")
    assert "setInterval(loadFinancialEngine" not in source
    assert not re.search(r"^\s*loadFinancialEngine\(\);", source, re.MULTILINE)
    body = _function_body(source, "refreshFinancialEngine")
    assert "try" in body and "catch" in body and "LOAD FAILED" in body
    assert "setInterval(refreshFinancialEngine, 60000)" in source


def test_time_page_uses_local_dates():
    assert "toISOString" not in _text("time.html")


def test_jobcost_init_and_report_catch_errors():
    source = _text("jobcost.html")
    init = _function_body(source, "init")
    assert "try" in init and "catch" in init
    report = _function_body(source, "loadReport")
    assert "try" in report and "catch" in report


def test_jobcost_keeps_the_project_load_error_on_screen():
    init = _function_body(_text("jobcost.html"), "init")
    assert re.search(r"if\s*\(\s*!\s*\(?\s*await loadProjects\(\)", init)


def test_customers_page_has_no_reset_debug_logging():
    assert "RESET DEBUG" not in _text("customers.html")


def test_loadbar_creates_one_supabase_client():
    source = _text("loadbar.html")
    assert source.count("createClient(") == 1
    assert "createClient(" not in _function_body(source, "loadProgress")


@pytest.mark.parametrize("page", PAGES, ids=lambda p: p.name)
def test_every_dashboard_links_back_to_the_menu(page):
    if page.name == "index.html":
        pytest.skip("the menu itself")
    assert 'href="index.html"' in page.read_text(encoding="utf-8")


@pytest.mark.parametrize("page", PAGES, ids=lambda p: p.name)
def test_every_page_has_a_favicon(page):
    assert '<link rel="icon" href="assets/cholo-icon2.png"' in page.read_text(encoding="utf-8")


@pytest.mark.parametrize("page", PAGES, ids=lambda p: p.name)
def test_supabase_script_is_pinned_with_sri(page):
    source = page.read_text(encoding="utf-8")
    tags = re.findall(r"<script[^>]*supabase-js[^>]*>", source)
    for tag in tags:
        assert f'src="{SUPABASE_JS_PIN}"' in tag
        assert 'integrity="sha384-' in tag
        assert 'crossorigin="anonymous"' in tag


def test_every_asset_is_used():
    used = "\n".join(p.read_text(encoding="utf-8") for p in PAGES)
    unused = [a.name for a in (MOBILE / "assets").glob("*.png") if f"assets/{a.name}" not in used]
    assert unused == []
