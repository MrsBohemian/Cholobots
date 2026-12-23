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
_SOLID_RELATION = re.compile(
    r'^\s*(\w+)\s+([|}][o|])--([o|][|{])\s+(\w+)\s*:\s*"(\w+)"\s*$', re.M
)
_BASELINE_FK_COLUMN = re.compile(
    r'ALTER TABLE ONLY "public"\."(\w+)"\s+ADD CONSTRAINT "[^"]+" FOREIGN KEY \("(\w+)"\) '
    r'REFERENCES "public"\."(\w+)"'
)
_ADDED_FK_COLUMN = re.compile(r"add\s+column\s+(?:if\s+not\s+exists\s+)?(\w+)\s+[^,;]*?references\s+public\.(\w+)", re.I)
_CREATE_TABLE = re.compile(
    r'create\s+table\s+(?:if\s+not\s+exists\s+)?(?:"?public"?\.)?"?(\w+)"?\s*\((.*?)\n\);', re.I | re.S
)
_COLUMN_LINE = re.compile(r'^\s*"?(\w+)"?\s+(.*?),?\s*$', re.M)
_ADD_COLUMN = re.compile(r"add\s+column\s+(?:if\s+not\s+exists\s+)?(\w+)\s+([^,;]*)", re.I)
_SET_NOT_NULL = re.compile(r"alter\s+column\s+(\w+)\s+(set|drop)\s+not\s+null", re.I)
_UNIQUE_KEY = re.compile(
    r'ALTER TABLE (?:ONLY )?"?(?:public"?\.)"?(\w+)"?\s+ADD CONSTRAINT "?\w+"?\s+(?:UNIQUE|PRIMARY KEY)\s*\(("?\w+"?(?:,\s*"?\w+"?)*)\)',
    re.I,
)
_UNIQUE_INDEX = re.compile(
    r'create\s+unique\s+index\s+(?:if\s+not\s+exists\s+)?"?\w+"?\s+on\s+(?:only\s+)?"?(?:public"?\.)"?(\w+)"?'
    r'(?:\s+using\s+"?\w+"?)?\s*\(([^)]*)\)',
    re.I,
)


def migrations_sql():
    return "\n".join(p.read_text() for p in sorted(MIGRATIONS.glob("*.sql")))


def foreign_key_pairs(sql):
    """Unordered (child, parent) table pairs for every foreign key in the migrations."""
    pairs = {frozenset(m.groups()) for m in _BASELINE_FK.finditer(sql)}
    for statement in _ALTER_STATEMENT.finditer(sql):
        for ref in _INLINE_REFERENCE.finditer(statement.group(2)):
            pairs.add(frozenset((statement.group(1), ref.group(1))))
    return pairs


def foreign_key_columns(sql):
    """{(child table, FK column): parent table} for every single-column foreign key."""
    fks = {(child, column): parent for child, column, parent in _BASELINE_FK_COLUMN.findall(sql)}
    for statement in _ALTER_STATEMENT.finditer(sql):
        for column, parent in _ADDED_FK_COLUMN.findall(statement.group(2)):
            fks[(statement.group(1), column)] = parent
    return fks


def not_null_columns(sql):
    """(table, column) pairs that are NOT NULL once every migration has run."""
    required = set()
    for table, body in _CREATE_TABLE.findall(sql):
        for column, rest in _COLUMN_LINE.findall(body):
            if column.upper() == "CONSTRAINT":
                continue
            if re.search(r"\bnot\s+null\b|\bprimary\s+key\b", rest, re.I):
                required.add((table, column))
    for statement in _ALTER_STATEMENT.finditer(sql):
        table, body = statement.group(1), statement.group(2)
        for column, rest in _ADD_COLUMN.findall(body):
            if re.search(r"\bnot\s+null\b|\bprimary\s+key\b", rest, re.I):
                required.add((table, column))
        for column, action in _SET_NOT_NULL.findall(body):
            if action.lower() == "set":
                required.add((table, column))
            else:
                required.discard((table, column))
    return required


def single_column_unique(sql):
    """(table, column) pairs covered by a one-column UNIQUE or PRIMARY KEY constraint or unique index."""
    unique = set()
    for table, columns in _UNIQUE_KEY.findall(sql) + _UNIQUE_INDEX.findall(sql):
        names = [c.strip().strip('"') for c in columns.split(",")]
        if len(names) == 1:
            unique.add((table, names[0]))
    return unique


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


def test_parsers_read_nullability_and_uniqueness():
    sql = migrations_sql()
    required, unique = not_null_columns(sql), single_column_unique(sql)
    assert ("crudo_projects", "contact_id") in required
    assert ("chisme_opportunities", "lead_id") not in required
    assert ("chisme_opportunities", "lead_id") in unique
    assert ("chisme_active", "contact_id") in unique
    assert ("chisme_notes", "source_lead_id") not in unique
    assert foreign_key_columns(sql)[("chisme_notes", "source_lead_id")] == "chisme_leads"


def test_solid_er_line_ends_match_the_schema():
    """Child end |o iff the FK column is unique on its own; parent end || iff it is NOT NULL."""
    sql = migrations_sql()
    fks, required, unique = foreign_key_columns(sql), not_null_columns(sql), single_column_unique(sql)
    wrong = []
    for diagram in er_diagrams(read_doc()):
        for child, child_end, parent_end, parent, column in _SOLID_RELATION.findall(diagram):
            line = f"{child} {child_end}--{parent_end} {parent} : {column}"
            if fks.get((child, column)) != parent:
                wrong.append(f"{line} (no FK {child}.{column} -> {parent})")
                continue
            want_child = "|o" if (child, column) in unique else "}o"
            want_parent = "||" if (child, column) in required else "o|"
            if (child_end, parent_end) != (want_child, want_parent):
                wrong.append(f"{line} (schema says {want_child}--{want_parent})")
    assert not wrong, f"solid lines whose ends do not match the schema: {wrong}"


def test_every_solid_er_line_is_checked_for_cardinality():
    doc = read_doc()
    solid = [r for r in er_relations(doc) if r[2] == "solid"]
    parsed = sum(len(_SOLID_RELATION.findall(d)) for d in er_diagrams(doc))
    assert parsed == len(solid), "a solid line has a shape the cardinality check cannot read"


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

