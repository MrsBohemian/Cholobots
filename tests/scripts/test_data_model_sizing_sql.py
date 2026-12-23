# ABOUTME: Static checks on scripts/sql/data_model_sizing.sql: every statement is one marked, read-only select.
# ABOUTME: Reads the SQL as text; tests/integration/test_data_model_sizing_sql.py runs each query on the seed.
import re
from pathlib import Path

SIZING_SQL = Path(__file__).resolve().parents[2] / "scripts" / "sql" / "data_model_sizing.sql"
_QUERY_MARKER = re.compile(r"^-- query: (\S+ \S+)\s*$", re.M)
_WRITE_WORD = re.compile(
    r"\b(insert|update|delete|alter|drop|create|truncate|grant|revoke|copy)\b", re.I
)


def strip_comments(sql):
    return "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--")).strip()


def sizing_statements():
    text = SIZING_SQL.read_text()
    markers = list(_QUERY_MARKER.finditer(text))
    blocks = []
    for i, marker in enumerate(markers):
        end = markers[i + 1].start() if i + 1 < len(markers) else len(text)
        blocks.append((marker.group(1), strip_comments(text[marker.end():end])))
    preamble = text[: markers[0].start()] if markers else text
    return strip_comments(preamble), blocks


def test_sizing_file_has_no_sql_outside_a_query_marker():
    preamble, statements = sizing_statements()
    assert statements, "no '-- query:' markers found"
    assert preamble == "", "SQL before the first '-- query:' marker would run unchecked"


def test_sizing_query_ids_are_unique():
    _, statements = sizing_statements()
    names = [name for name, _ in statements]
    assert len(names) == len(set(names))


def test_sizing_file_has_no_writes():
    _, statements = sizing_statements()
    for name, code in statements:
        assert code.lower().startswith("select"), name
        assert code.endswith(";") and code.count(";") == 1, name
        assert not _WRITE_WORD.search(code), name
