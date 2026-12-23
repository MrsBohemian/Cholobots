# ABOUTME: Runs every query in scripts/sql/data_model_sizing.sql read-only against the seeded local stack.
# ABOUTME: Catches a mistyped table or column before the file is run against the hosted project.
import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

SIZING_SQL = Path(__file__).resolve().parents[2] / "scripts" / "sql" / "data_model_sizing.sql"
_MARKER = re.compile(r"^-- query: (\S+ \S+)\s*$", re.M)


def sizing_queries():
    text = SIZING_SQL.read_text()
    markers = list(_MARKER.finditer(text))
    return [
        (m.group(1), text[m.end(): markers[i + 1].start() if i + 1 < len(markers) else len(text)].strip())
        for i, m in enumerate(markers)
    ]


@pytest.mark.parametrize("name,sql", sizing_queries(), ids=[n for n, _ in sizing_queries()])
def test_each_sizing_query_runs_read_only_on_the_seed(pg_conn, name, sql):
    pg_conn.execute("begin read only")
    try:
        cursor = pg_conn.execute(sql)
        cursor.fetchall()
        assert cursor.description is not None
        assert [col.name for col in cursor.description] == ["check_name", "n", "sample"]
    finally:
        pg_conn.execute("rollback")

