# ABOUTME: Keeps docs/data-model.md in step with supabase/migrations/ (tables, views, foreign keys).
# ABOUTME: Reads Markdown and SQL as text; imports no bot module and needs no environment.
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))
import check_schema_coverage as csc  # noqa: E402

DOC_PATH = REPO_ROOT / "docs" / "data-model.md"
MIGRATIONS = REPO_ROOT / "supabase" / "migrations"

_RELATION = re.compile(
    r"^\s*(\w+)\s+[|}o]{1,2}(--|\.\.)[|{o]{1,2}\s+(\w+)\s*:\s*(.+)$", re.M
)
_ENTITY_BLOCK = re.compile(r"^\s*(\w+)\s*\{", re.M)
_BASELINE_FK = re.compile(
    r'ALTER TABLE ONLY "public"\."(\w+)"\s+ADD CONSTRAINT "[^"]+" FOREIGN KEY \("\w+"\) '
    r'REFERENCES "public"\."(\w+)"'
)
_ALTER_STATEMENT = re.compile(r"alter\s+table\s+(?:if\s+exists\s+)?public\.(\w+)(.*?);", re.I | re.S)
_INLINE_REFERENCE = re.compile(r"references\s+public\.(\w+)", re.I)
_LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")


def migrations_sql():
    return "\n".join(p.read_text() for p in sorted(MIGRATIONS.glob("*.sql")))


def foreign_key_pairs(sql):
    """Unordered (child, parent) table pairs for every foreign key in the migrations."""
    pairs = {frozenset(m.groups()) for m in _BASELINE_FK.finditer(sql)}
    for statement in _ALTER_STATEMENT.finditer(sql):
        for ref in _INLINE_REFERENCE.finditer(statement.group(2)):
            pairs.add(frozenset((statement.group(1), ref.group(1))))
    return pairs


def er_diagrams(doc):
    blocks = re.findall(r"```mermaid\n(.*?)```", doc, re.S)
    return [b for b in blocks if b.lstrip().startswith("erDiagram")]


def er_relations(doc):
    """(left, right, style, label) for every relationship line, style 'solid' or 'dotted'."""
    found = []
    for diagram in er_diagrams(doc):
        for left, line, right, label in _RELATION.findall(diagram):
            found.append((left, right, "solid" if line == "--" else "dotted", label.strip()))
    return found


def er_entities(doc):
    names = set()
    for diagram in er_diagrams(doc):
        names.update(_ENTITY_BLOCK.findall(diagram))
        for left, _line, right, _label in _RELATION.findall(diagram):
            names.update((left, right))
    return names


def read_doc():
    assert DOC_PATH.is_file(), "docs/data-model.md is missing"
    return DOC_PATH.read_text()


def test_parsers_find_the_foreign_keys_and_objects():
    objects = csc.schema_objects(migrations_sql())
    assert len(foreign_key_pairs(migrations_sql())) >= 38
    assert "chisme_contacts" in objects
    assert objects["chisme_dashboard_contacts"]["kind"] == "view"


def test_every_schema_object_is_in_the_doc():
    names = set(csc.schema_objects(migrations_sql()))
    missing = sorted(names - er_entities(read_doc()))
    assert not missing, f"tables or views missing from the ER diagrams: {missing}"


def test_every_er_entity_is_a_schema_object():
    names = set(csc.schema_objects(migrations_sql()))
    unknown = sorted(er_entities(read_doc()) - names)
    assert not unknown, f"ER entities that are not a table or view in the migrations: {unknown}"


def test_solid_er_lines_are_foreign_keys():
    fks = foreign_key_pairs(migrations_sql())
    invented = sorted(
        f"{left} -- {right}"
        for left, right, style, _ in er_relations(read_doc())
        if style == "solid" and frozenset((left, right)) not in fks
    )
    assert not invented, f"solid lines with no foreign key behind them: {invented}"


def test_every_foreign_key_is_drawn():
    solid = {
        frozenset((left, right))
        for left, right, style, _ in er_relations(read_doc())
        if style == "solid"
    }
    undrawn = sorted(" / ".join(sorted(p)) for p in foreign_key_pairs(migrations_sql()) - solid)
    assert not undrawn, f"foreign keys not drawn as a solid line: {undrawn}"


def test_dotted_er_lines_say_what_they_match_on():
    unlabelled = [
        f"{left} .. {right}: {label}"
        for left, right, style, label in er_relations(read_doc())
        if style == "dotted" and not re.search(r"\b(text|soft|view)\b|\bno FK\b|\bbigint\b", label)
    ]
    assert not unlabelled, f"dotted lines whose label names no matching column or kind: {unlabelled}"


def test_doc_links_resolve():
    doc = read_doc()
    broken = []
    for target in _LINK.findall(doc):
        if re.match(r"[a-z]+:", target) or target.startswith("#"):
            continue
        if not (DOC_PATH.parent / target.split("#")[0]).exists():
            broken.append(target)
    assert not broken, f"relative links that do not resolve: {broken}"


def test_doc_marks_legacy_stores_with_their_removal_story():
    doc = read_doc()
    stores = doc.split("## Stores and who uses them", 1)[1].split("## How a person is identified", 1)[0]
    assert "#410" in stores and "#411" in stores


def test_doc_has_the_identity_and_clock_sections():
    doc = read_doc()
    for heading in (
        "## Stores and who uses them",
        "## How a person is identified",
        "## How a customer and a job are identified",
        "## Clocks and timestamp columns",
    ):
        assert heading in doc


SIZING_SQL = REPO_ROOT / "scripts" / "sql" / "data_model_sizing.sql"
_QUERY_MARKER = re.compile(r"^-- query: (\S+ \S+)\s*$", re.M)
_WRITE_WORD = re.compile(
    r"\b(insert|update|delete|alter|drop|create|truncate|grant|revoke|copy)\b", re.I
)


def sizing_statements():
    text = SIZING_SQL.read_text()
    markers = list(_QUERY_MARKER.finditer(text))
    blocks = []
    for i, marker in enumerate(markers):
        end = markers[i + 1].start() if i + 1 < len(markers) else len(text)
        code = "\n".join(
            line for line in text[marker.end():end].splitlines() if not line.lstrip().startswith("--")
        )
        blocks.append((marker.group(1), code.strip()))
    return blocks


def test_sizing_file_has_no_writes():
    statements = sizing_statements()
    assert len(statements) == 18
    for name, code in statements:
        assert code.lower().startswith("select"), name
        assert code.endswith(";") and code.count(";") == 1, name
        assert not _WRITE_WORD.search(code), name
