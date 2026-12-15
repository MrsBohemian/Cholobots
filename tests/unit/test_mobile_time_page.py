# ABOUTME: Runs mobile/time.html's inline script in Node with a fake Supabase client and DOM (bug #198).
# ABOUTME: Pins that the Time page reads the metiche_weekly snapshot of each shown day's Chicago week.
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
TIME_PAGE = REPO_ROOT / "mobile" / "time.html"

pytestmark = pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")

# Loads the page script into a vm context whose clock is frozen at NOW, whose
# Supabase client answers from ROWS (filtering .in(), ordering by id, honouring
# .limit()/.single()), and whose DOM records what each row renders.
RUNNER = r"""
const vm = require("vm");
const { script, now, rows } = JSON.parse(require("fs").readFileSync(0, "utf8"));

const RealDate = Date;
class FakeDate extends RealDate {
  constructor(...args) { super(...(args.length ? args : [now])); }
  static now() { return new RealDate(now).getTime(); }
}

function query() {
  let result = rows.slice();
  let single = false;
  const builder = {
    select() { return builder; },
    in(column, values) { result = result.filter(r => values.includes(r[column])); return builder; },
    order(column, { ascending }) {
      result.sort((a, b) => (ascending ? a[column] - b[column] : b[column] - a[column]));
      return builder;
    },
    limit(n) { result = result.slice(0, n); return builder; },
    single() { single = true; return builder; },
    then(resolve) {
      if (single) {
        return resolve(result.length === 1
          ? { data: result[0], error: null }
          : { data: null, error: { message: "expected one row" } });
      }
      return resolve({ data: result, error: null });
    },
  };
  return builder;
}

const elements = {};
function element(tag) {
  return {
    tag, children: [], className: "", textContent: "",
    set innerHTML(_) { this.children = []; },
    appendChild(child) { this.children.push(child); },
  };
}
const document = {
  createElement: element,
  getElementById(id) { return (elements[id] ||= element("div")); },
};

const context = vm.createContext({
  Date: FakeDate, Intl, console, Map, Set, Array, JSON,
  document,
  supabase: { createClient: () => ({ from: () => query() }) },
  setInterval: () => 0,
});
vm.runInContext(script, context);

setImmediate(() => {
  const row = id => (elements[id]?.children || []).map(card => ({
    day: card.children[0].textContent,
    tasks: card.children[1].children.map(li => li.textContent),
  }));
  process.stdout.write(JSON.stringify({
    status: elements.status?.textContent,
    heaven: row("heaven-row"),
    daniel: row("daniel-row"),
  }));
});
"""


def page_script() -> str:
    html = TIME_PAGE.read_text(encoding="utf-8")
    scripts = re.findall(r"<script>(.*?)</script>", html, flags=re.DOTALL)
    assert len(scripts) == 1, "time.html should have exactly one inline script"
    return scripts[0]


def render(now: str, rows: list[dict]) -> dict:
    # The phone runs in UTC so that a Chicago-versus-phone date difference shows up.
    env = {**os.environ, "TZ": "UTC"}
    proc = subprocess.run(
        ["node", "-e", RUNNER],
        input=json.dumps({"script": page_script(), "now": now, "rows": rows}),
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


def snapshot(row_id: int, week_of: str, heaven: dict | None = None, daniel: dict | None = None) -> dict:
    return {
        "id": row_id,
        "week_of": week_of,
        "created_at": "2026-12-01T00:00:00Z",
        "calendar_json": {"Heaven": heaven or {}, "Daniel": daniel or {}},
    }


def test_a_newer_snapshot_of_last_week_does_not_hide_this_weeks_plan():
    # A !mschedule started Sunday night saves under last week's week_of after this
    # week's snapshot already exists, so the newest row by id is the wrong week.
    rows = [
        snapshot(10, "2026-12-14", heaven={"2026-12-15": ["Olive kitchen faucet (Test)"]},
                 daniel={"2026-12-16": ["Order wire nuts"]}),
        snapshot(11, "2026-12-07", heaven={"2026-12-13": ["Sunday cleanup"]}),
    ]

    page = render("2026-12-15T15:00:00Z", rows)

    assert page["status"] == "Live"
    assert [d["day"] for d in page["heaven"]] == ["Tue, Dec 15", "Wed, Dec 16", "Thu, Dec 17", "Fri, Dec 18"]
    assert page["heaven"][0]["tasks"] == ["Olive kitchen faucet (Test)"]
    assert page["daniel"][1]["tasks"] == ["Order wire nuts"]


def test_the_newest_snapshot_of_a_week_wins():
    rows = [
        snapshot(3, "2026-12-14", heaven={"2026-12-15": ["Old plan"]}),
        snapshot(4, "2026-12-14", heaven={"2026-12-15": ["New plan"]}),
    ]

    page = render("2026-12-15T15:00:00Z", rows)

    assert page["heaven"][0]["tasks"] == ["New plan"]


def test_days_follow_the_bots_chicago_date_not_the_phones():
    # 04:00 UTC Monday is still Sunday evening in Chicago, inside last week.
    rows = [snapshot(7, "2026-12-07", heaven={"2026-12-13": ["Sunday cleanup"]})]

    page = render("2026-12-14T04:00:00Z", rows)

    assert page["heaven"][0] == {"day": "Sun, Dec 13", "tasks": ["Sunday cleanup"]}
    assert [d["day"] for d in page["heaven"][1:]] == ["Mon, Dec 14", "Tue, Dec 15", "Wed, Dec 16"]
    assert all(d["tasks"] == ["Open"] for d in page["heaven"][1:])


def test_a_week_with_no_snapshot_yet_shows_open_days_and_stays_live():
    rows = [snapshot(9, "2026-12-07", heaven={"2026-12-11": ["Last Friday"]})]

    page = render("2026-12-14T15:00:00Z", rows)

    assert page["status"] == "Live"
    assert all(d["tasks"] == ["Open"] for d in page["heaven"] + page["daniel"])


def test_an_empty_table_shows_open_days_instead_of_load_failed():
    page = render("2026-12-14T15:00:00Z", [])

    assert page["status"] == "Live"
    assert all(d["tasks"] == ["Open"] for d in page["heaven"] + page["daniel"])
