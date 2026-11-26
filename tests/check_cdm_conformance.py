#!/usr/bin/env python3
"""Static conformance checks for the OMOP CDM upgrade. Standard library only; no Spark needed.

Checks:
  1. The DDL notebook defines exactly the tables and columns (same names, same order) of the
     OHDSI field-level specification for the target CDM version.
  2. Every positional ``INSERT [OVERWRITE|INTO] <cdm table> SELECT ...`` in a ``*-omop54-*.sql``
     notebook has the same number of top-level select items as the target table has columns, every
     item is named (alias or bare column), and the names match the target columns in order.
  3. The STEM routing (meta/stem_routing.json) names only CDM v5.4 tables and columns.
  4. Every source's stage SQL (sources/*/stage.sql) meets the contract in sources/contract.json:
     required views exist, event views have the required columns and no unknown ones, only known
     placeholders are used, and the file does not write to any table.
  5. No notebook still refers to the old OMOP531 database or to tables removed in v5.4.

Usage:
    python3 tests/check_cdm_conformance.py [--cdm-version 5.4]

Exit code 0 means all checks passed.
"""

from __future__ import annotations

import argparse
import csv
import re
import sys
from collections import OrderedDict
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
REMOVED_IN_54 = {"attribute_definition", "cohort_attribute"}


def spec_tables(spec_dir: Path, version: str) -> "OrderedDict[str, list[str]]":
    out: "OrderedDict[str, list[str]]" = OrderedDict()
    with (spec_dir / f"OMOP_CDMv{version}_Field_Level.csv").open(encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            out.setdefault(r["cdmTableName"].strip().lower(), []).append(r["cdmFieldName"].strip().strip('"').lower())
    return out


def strip_sql_comments(sql: str) -> str:
    """Remove ``--`` comments (including ``-- MAGIC`` notebook lines) and blank out string
    literals, in a single pass so an apostrophe inside a comment cannot open a string."""
    out, i, n = [], 0, len(sql)
    while i < n:
        ch = sql[i]
        if ch == "-" and sql.startswith("--", i):
            j = sql.find("\n", i)
            i = n if j == -1 else j
            continue
        if ch == "'":
            j = i + 1
            while j < n and sql[j] != "'":
                j += 2 if sql[j] == "\\" else 1
            out.append("''")
            i = j + 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def code_cells(nb_text: str) -> str:
    """Return the notebook text without markdown (``%md``) cells, so documentation that
    mentions old names is not flagged."""
    keep = []
    for cell in re.split(r"\n(?:--|#) COMMAND -{10}\n", nb_text):
        first_magic = re.search(r"^(?:--|#) MAGIC\s*(%\w+)", cell, re.M)
        if first_magic and first_magic.group(1) == "%md":
            continue
        keep.append(cell)
    return "\n".join(keep)


def ddl_tables(nb_text: str) -> "OrderedDict[str, list[str]]":
    out: "OrderedDict[str, list[str]]" = OrderedDict()
    body = strip_sql_comments(nb_text)
    for m in re.finditer(r"CREATE\s+OR\s+REPLACE\s+TABLE\s+(\w+)\s*\((.*?)\)\s*USING\s+DELTA", body, re.S | re.I):
        cols = []
        for line in m.group(2).split(","):
            line = line.strip()
            if line:
                cols.append(line.split()[0].lower())
        out[m.group(1).lower()] = cols
    return out


def split_top_level(expr: str) -> list[str]:
    items, depth, cur = [], 0, []
    for ch in expr:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            items.append("".join(cur).strip())
            cur = []
        else:
            cur.append(ch)
    if "".join(cur).strip():
        items.append("".join(cur).strip())
    return items


def select_list(sql_after_insert: str) -> list[str] | None:
    """Return the top-level select items of the first SELECT that follows the INSERT target."""
    m = re.match(r"\s*SELECT\b(.*)", sql_after_insert, re.S | re.I)
    if not m:
        return None
    rest, depth, i = m.group(1), 0, 0
    while i < len(rest):
        ch = rest[i]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif depth == 0 and re.match(r"\bFROM\b", rest[i:], re.I) and (i == 0 or not rest[i - 1].isalnum() and rest[i - 1] != "_"):
            return split_top_level(rest[:i])
        i += 1
    return split_top_level(rest.rstrip().rstrip(";"))  # SELECT without FROM


def alias_of(item: str) -> str | None:
    m = re.search(r"(?:\bAS\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*$", item, re.I)
    if not m:
        return None
    candidate = m.group(1).lower()
    # a bare column reference like p.person_id has an implicit name
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*", item.strip()):
        return item.strip().split(".")[-1].lower()
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", item.strip()):
        return item.strip().lower()
    if re.search(r"\bAS\s+" + re.escape(m.group(1)) + r"\s*$", item, re.I) or re.search(r"[)\w'\"]\s+" + re.escape(m.group(1)) + r"\s*$", item):
        return candidate
    return None


def check_inserts(etl_text: str, ddl: dict[str, list[str]]) -> list[str]:
    errors = []
    body = strip_sql_comments(etl_text)
    for m in re.finditer(r"INSERT\s+(?:OVERWRITE|INTO)\s+(?:TABLE\s+)?(\w+)\s*(\(|SELECT\b|select\b)", body, re.I):
        table = m.group(1).lower()
        if table not in ddl:
            continue  # helper / temp tables
        if m.group(2) == "(":
            continue  # explicit column list: validated by Spark at runtime
        items = select_list(body[m.start(2):])
        if items is None:
            errors.append(f"{table}: could not parse SELECT list")
            continue
        cols = ddl[table]
        if len(items) != len(cols):
            errors.append(f"{table}: INSERT supplies {len(items)} values, table has {len(cols)} columns")
            continue
        aliases = [alias_of(i) for i in items]
        unnamed = [pos for pos, a in enumerate(aliases, 1) if not a]
        if unnamed:
            # Positional inserts must name every value: a column reorder between CDM versions (for example
            # condition_status_concept_id in v5.4) keeps the count right but silently shifts the data.
            errors.append(f"{table}: values at positions {unnamed} have no column name (add 'AS <column>')")
            continue
        for pos, (a, c) in enumerate(zip(aliases, cols), 1):
            if a != c:
                errors.append(f"{table}: position {pos} is '{a}', expected '{c}'")
    return errors


def check_routing(routing: dict, spec: "OrderedDict[str, list[str]]") -> list[str]:
    errors = []
    tables = routing["tables"]
    for d, t in list(routing["domain_tables"].items()) + [("fallback", routing["fallback_table"])]:
        if t not in tables:
            errors.append(f"domain {d} routes to {t}, which has no column mapping")
    for t, tdef in tables.items():
        if t not in spec:
            errors.append(f"{t} is not a CDM table")
            continue
        if tdef["id"] != spec[t][0]:
            errors.append(f"{t}: id column {tdef['id']} is not the primary key {spec[t][0]}")
        for c in tdef["columns"]:
            if c not in spec[t]:
                errors.append(f"{t}: column {c} is not in the CDM spec")
            if c in (tdef["id"], "person_id"):
                errors.append(f"{t}: {c} is filled by the loader and must not be mapped")
    return errors


def check_stage_sql(path: Path, contract: dict) -> list[str]:
    errors = []
    raw = path.read_text(encoding="utf-8")
    body = strip_sql_comments(raw)
    if re.search(r"\b(INSERT|MERGE|UPDATE|DELETE|DROP|TRUNCATE|ALTER)\b", body, re.I):
        errors.append("stage SQL must only create temporary views (found a write statement)")
    for ph in set(re.findall(r"\{\w+\}", body)):
        if ph not in contract["placeholders"]:
            errors.append(f"unknown placeholder {ph}")
    views = {}
    for m in re.finditer(r"CREATE\s+OR\s+REPLACE\s+TEMP(?:ORARY)?\s+VIEW\s+(\w+)\s+AS\s*", body, re.I):
        views[m.group(1)] = body[m.end():]
    for v, d in contract["views"].items():
        if d["required"] and v not in views:
            errors.append(f"missing view {v}")
    event_cols = contract["event_columns"]
    required = [c for c, d in event_cols.items() if d.get("required")]
    events = [v for v in views if v.startswith(contract["event_view_prefix"])]
    if not events:
        errors.append(f"no {contract['event_view_prefix']}* views")
    for v, rest in views.items():
        is_event = v in events
        if not is_event and v not in contract["views"]:
            continue  # helper view
        items = select_list(rest)
        if items is None:
            errors.append(f"{v}: could not parse the SELECT list")
            continue
        aliases = [alias_of(i) for i in items]
        if None in aliases:
            errors.append(f"{v}: select items without a column name: {[i for i, a in zip(items, aliases) if not a][:3]}")
        names = {a for a in aliases if a}
        need = required if is_event else contract["views"][v]["required_columns"]
        errors += [f"{v}: missing column {c}" for c in need if c not in names]
        if is_event:
            errors += [f"{v}: unknown column {c}" for c in sorted(names) if c not in event_cols]
    return errors


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cdm-version", default="5.4")
    args = ap.parse_args()
    v = args.cdm_version
    tag = v.replace(".", "")
    spec = spec_tables(REPO / "tools" / f"ohdsi_cdm_v{v}", v)
    ddl_nb = REPO / f"2-omop{tag}-cdm-setup.sql"
    errors: list[str] = []

    ddl = ddl_tables(ddl_nb.read_text(encoding="utf-8"))
    for t in spec:
        if t not in ddl:
            errors.append(f"DDL: missing table {t}")
        elif ddl[t] != spec[t]:
            errors.append(f"DDL: {t} columns differ from spec.\n   spec: {spec[t]}\n   ddl:  {ddl[t]}")
    for t in ddl:
        if t not in spec:
            errors.append(f"DDL: table {t} is not in the CDM v{v} spec")

    n_inserts = 0
    for extra in sorted(REPO.glob(f"*-omop{tag}-*.sql")):
        if extra.name == ddl_nb.name:
            continue
        text = extra.read_text(encoding="utf-8")
        n_inserts += len(re.findall(r"INSERT\s+(?:OVERWRITE|INTO)\s+(?:TABLE\s+)?\w+", strip_sql_comments(text), re.I))
        errors += [f"{extra.name}: {e}" for e in check_inserts(text, ddl)]

    import json
    errors += [f"meta/stem_routing.json: {e}" for e in check_routing(json.loads((REPO / "meta" / "stem_routing.json").read_text()), spec)]
    contract = json.loads((REPO / "sources" / "contract.json").read_text())
    stage_files = sorted(REPO.glob("sources/*/stage.sql"))
    if not stage_files:
        errors.append("no sources/*/stage.sql found")
    for f in stage_files:
        errors += [f"{f.relative_to(REPO)}: {e}" for e in check_stage_sql(f, contract)]
    for prof in sorted((REPO / "meta" / "source_profiles").glob("*.json")):
        pdata = json.loads(prof.read_text())
        for key in ("source_dictionary", "stage_sql"):
            if key in pdata and not (REPO / pdata[key]).exists():
                errors.append(f"{prof.name}: {key} {pdata[key]} does not exist")

    for nb in sorted(REPO.glob("*.sql")) + sorted(REPO.glob("*.py")) + sorted(REPO.glob("*.r")):
        text = code_cells(nb.read_text(encoding="utf-8", errors="replace"))
        if re.search(r"\bOMOP531\b", text, re.I):
            errors.append(f"{nb.name}: still references OMOP531")
        for removed in REMOVED_IN_54:
            if re.search(rf"\b{removed}\b", text, re.I) and nb.name != Path(__file__).name:
                errors.append(f"{nb.name}: references {removed}, which is not part of CDM v{v}")

    print(f"Spec: {len(spec)} tables. DDL: {len(ddl)} tables. CDM INSERT statements scanned: {n_inserts}. "
          f"Stage SQL files: {len(stage_files)}.")
    if errors:
        print(f"FAILED ({len(errors)} issue(s)):")
        for e in errors:
            print(" -", e)
        return 1
    print("All conformance checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
