#!/usr/bin/env python3
"""Generate DQX data quality checks for the OMOP CDM from the OHDSI specification CSVs.

The checks follow the categories of the OHDSI Data Quality Dashboard (DQD):

| DQD check                           | DQX function     | Criticality | Source in the OHDSI spec              |
|-------------------------------------|------------------|-------------|---------------------------------------|
| isRequired                          | is_not_null      | error       | Field_Level.isRequired                |
| isPrimaryKey                        | is_unique        | error       | Field_Level.isPrimaryKey              |
| isForeignKey (to person/visit/...)  | foreign_key      | error       | Field_Level.fkTableName/fkFieldName   |
| fkConcept (to CONCEPT)              | foreign_key      | warn        | Field_Level.fkTableName = CONCEPT     |
| plausibleTemporalAfter              | sql_expression   | warn        | *_end_date vs *_start_date pairs      |
| plausibleValueLow/High (birth year) | sql_expression   | warn        | person.year_of_birth                  |
| standardConceptRecordCompleteness   | sql_expression   | warn        | Table_Level.conceptPrefix             |

Dataset-level checks (one SQL aggregate per check, across tables), run by 8-omop54-data-quality after the
row-level DQX checks and written to the same results table:

| DQD check               | Rule                                                                      | Criticality | Threshold |
|-------------------------|---------------------------------------------------------------------------|-------------|-----------|
| isStandardValidConcept  | the table's main concept (conceptPrefix) is 0 or a valid standard concept | error       | 0%        |
| plausibleAfterBirth     | the event date is not before the year of birth                            | warn        | 1%        |
| plausibleBeforeDeath    | the event date is not more than 60 days after death                       | warn        | 1%        |
| withinObservationPeriod | the event date falls inside one of the person's observation periods       | warn        | 5%        |

The event date is the first ``*_start_date`` or ``*_date`` column of each table with a ``person_id``.

Output: dq/omop<tag>_dqx_checks.json, read by 8-omop54-data-quality. Reference tables are written as
``{catalog}.{cdm_schema}.<table>`` placeholders and resolved at run time.

Usage:
    python3 tools/generate_dq_checks.py [--cdm-version 5.4]
"""

from __future__ import annotations

import argparse
import csv
import json
from collections import OrderedDict
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

# Error-level FK targets (structural integrity). FKs to CONCEPT are reported as warnings.
STRUCTURAL_FK_TABLES = {
    "person", "visit_occurrence", "visit_detail", "provider", "care_site", "location",
    "episode", "note", "specimen", "payer_plan_period",
}

# Thresholds (percentage of failing rows that is still acceptable), following DQD defaults in spirit.
THRESHOLDS = {"error": 0.0, "warn": 5.0}
STANDARD_CONCEPT_THRESHOLD = 5.0


def is_true(v: str | None) -> bool:
    return (v or "").strip().upper() in ("TRUE", "YES")


def load(spec_dir: Path, version: str):
    fields: "OrderedDict[str, list[dict]]" = OrderedDict()
    with (spec_dir / f"OMOP_CDMv{version}_Field_Level.csv").open(encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            fields.setdefault(r["cdmTableName"].strip().lower(), []).append(r)
    tables = {}
    with (spec_dir / f"OMOP_CDMv{version}_Table_Level.csv").open(encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            tables[r["cdmTableName"].strip().lower()] = r
    return fields, tables


def check(table, name, dqd, criticality, function, arguments, threshold=None):
    return {
        "table": table,
        "dqd_check": dqd,
        "threshold_pct": THRESHOLDS[criticality] if threshold is None else threshold,
        "dqx": {
            "name": name,
            "criticality": criticality,
            "check": {"function": function, "arguments": arguments},
        },
    }


def build(fields, tables) -> list[dict]:
    pks = {}
    for t, rows in fields.items():
        cols = [r["cdmFieldName"].strip().lower() for r in rows if is_true(r["isPrimaryKey"])]
        if len(cols) == 1:
            pks[t] = cols[0]

    out: list[dict] = []
    for t, rows in fields.items():
        names = [r["cdmFieldName"].strip().lower() for r in rows]
        for r in rows:
            c = r["cdmFieldName"].strip().lower()
            if is_true(r["isRequired"]):
                out.append(check(t, f"{t}.{c}.is_required", "isRequired", "error", "is_not_null", {"column": c}))
            if is_true(r["isPrimaryKey"]) and pks.get(t) == c:
                out.append(check(t, f"{t}.{c}.is_primary_key", "isPrimaryKey", "error", "is_unique", {"columns": [c]}))
            if is_true(r["isForeignKey"]):
                rt = (r["fkTableName"] or "").strip().lower()
                rc = (r["fkFieldName"] or "").strip().lower()
                if pks.get(rt) != rc or rt == t:
                    continue  # only single-column PK targets; self-references skipped
                crit = "error" if rt in STRUCTURAL_FK_TABLES else ("warn" if rt == "concept" else None)
                if crit is None:
                    continue
                dqd = "fkConcept" if rt == "concept" else "isForeignKey"
                out.append(
                    check(
                        t, f"{t}.{c}.fk_{rt}", dqd, crit, "foreign_key",
                        {"columns": [c], "ref_columns": [rc], "ref_table": "{catalog}.{cdm_schema}." + rt},
                    )
                )
        # plausibleTemporalAfter: end >= start
        for c in names:
            if not c.endswith("_end_date"):
                continue
            stem = c[: -len("_end_date")]
            start = next((s for s in (f"{stem}_start_date", f"{stem}_date") if s in names), None)
            if start:
                out.append(
                    check(
                        t, f"{t}.{c}.after_{start}", "plausibleTemporalAfter", "warn", "sql_expression",
                        {"expression": f"{c} IS NULL OR {start} IS NULL OR {c} >= {start}",
                         "msg": f"{c} is before {start}", "columns": [c, start]},
                    )
                )
        if t == "person":
            out.append(
                check(
                    t, "person.year_of_birth.plausible", "plausibleValueLow/High", "warn", "sql_expression",
                    {"expression": "year_of_birth IS NULL OR year_of_birth BETWEEN 1850 AND year(current_date())",
                     "msg": "year_of_birth outside 1850..current year", "columns": ["year_of_birth"]},
                )
            )
        prefix = (tables.get(t, {}).get("conceptPrefix") or "").strip().lower()
        if prefix and prefix != "na":
            concept_col = f"{prefix.rstrip('_')}_concept_id"
            if concept_col in names:
                out.append(
                    check(
                        t, f"{t}.{concept_col}.standard_concept_completeness", "standardConceptRecordCompleteness",
                        "warn", "sql_expression",
                        {"expression": f"{concept_col} IS NOT NULL AND {concept_col} <> 0",
                         "msg": f"{concept_col} is not mapped to a standard concept (0 or NULL)", "columns": [concept_col]},
                        threshold=STANDARD_CONCEPT_THRESHOLD,
                    )
                )
    return out


DATASET_THRESHOLDS = {"isStandardValidConcept": 0.0, "plausibleAfterBirth": 1.0, "plausibleBeforeDeath": 1.0, "withinObservationPeriod": 5.0}
NO_OBSERVATION_PERIOD_CHECK = {"observation_period", "death", "payer_plan_period", "condition_era", "drug_era", "dose_era", "episode"}


def event_date(names: list[str]) -> str | None:
    for c in names:
        if c.endswith("_start_date") or (c.endswith("_date") and not any(c.endswith(x) for x in ("_end_date", "verbatim_end_date", "valid_start_date", "valid_end_date"))):
            return c
    return None


def dataset_check(table, column, dqd, criticality, sql, pk=None):
    return {"table": table, "column": column, "dqd_check": dqd, "criticality": criticality,
            "threshold_pct": DATASET_THRESHOLDS[dqd], "name": f"{table}.{column}.{dqd}", "sql": " ".join(sql.split())}


def build_dataset(fields, tables) -> list[dict]:
    cdm = "{catalog}.{cdm_schema}"
    out = []
    for t, rows in fields.items():
        names = [r["cdmFieldName"].strip().lower() for r in rows]
        pk = next((r["cdmFieldName"].strip().lower() for r in rows if is_true(r["isPrimaryKey"])), None)
        prefix = (tables.get(t, {}).get("conceptPrefix") or "").strip().lower()
        concept_col = f"{prefix.rstrip('_')}_concept_id" if prefix and prefix != "na" else None
        if concept_col in names:
            out.append(dataset_check(t, concept_col, "isStandardValidConcept", "error", f"""
                SELECT count_if(x.{concept_col} <> 0 AND NOT (c.standard_concept <=> 'S' AND coalesce(c.invalid_reason, '') = '')) AS num_violated,
                       count(x.{concept_col}) AS num_denominator
                FROM {cdm}.{t} x LEFT JOIN {cdm}.concept c ON c.concept_id = x.{concept_col}"""))
        if "person_id" not in names or t == "person":
            continue
        d = event_date(names)
        if not d:
            continue
        out.append(dataset_check(t, d, "plausibleAfterBirth", "warn", f"""
            SELECT count_if(year(x.{d}) < p.year_of_birth) AS num_violated, count(x.{d}) AS num_denominator
            FROM {cdm}.{t} x JOIN {cdm}.person p ON p.person_id = x.person_id"""))
        if t != "death":
            out.append(dataset_check(t, d, "plausibleBeforeDeath", "warn", f"""
                SELECT count_if(x.{d} > date_add(dd.death_date, 60)) AS num_violated, count(x.{d}) AS num_denominator
                FROM {cdm}.{t} x LEFT JOIN (SELECT person_id, min(death_date) AS death_date FROM {cdm}.death GROUP BY person_id) dd
                  ON dd.person_id = x.person_id"""))
        if t not in NO_OBSERVATION_PERIOD_CHECK and pk:
            out.append(dataset_check(t, d, "withinObservationPeriod", "warn", f"""
                SELECT count(DISTINCT CASE WHEN x.{d} IS NOT NULL THEN x.{pk} END)
                         - count(DISTINCT CASE WHEN op.person_id IS NOT NULL THEN x.{pk} END) AS num_violated,
                       count(DISTINCT CASE WHEN x.{d} IS NOT NULL THEN x.{pk} END) AS num_denominator
                FROM {cdm}.{t} x LEFT JOIN {cdm}.observation_period op
                  ON op.person_id = x.person_id AND x.{d} BETWEEN op.observation_period_start_date AND op.observation_period_end_date"""))
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cdm-version", default="5.4")
    args = ap.parse_args()
    v = args.cdm_version
    tag = v.replace(".", "")
    fields, tables = load(REPO_ROOT / "tools" / f"ohdsi_cdm_v{v}", v)
    checks = build(fields, tables)
    dataset = build_dataset(fields, tables)
    out = REPO_ROOT / "dq" / f"omop{tag}_dqx_checks.json"
    out.parent.mkdir(exist_ok=True)
    doc = {
        "cdm_version": v,
        "generated_by": "tools/generate_dq_checks.py",
        "thresholds_pct": {**THRESHOLDS, "standard_concept_completeness": STANDARD_CONCEPT_THRESHOLD},
        "checks": checks,
        "dataset_thresholds_pct": DATASET_THRESHOLDS,
        "dataset_checks": dataset,
    }
    out.write_text(json.dumps(doc, indent=1) + "\n", encoding="utf-8")
    by = {}
    for c in checks:
        by[c["dqd_check"]] = by.get(c["dqd_check"], 0) + 1
    for c in dataset:
        by[c["dqd_check"]] = by.get(c["dqd_check"], 0) + 1
    print(f"Wrote {out} ({len(checks)} row-level and {len(dataset)} dataset-level checks): {by}")


if __name__ == "__main__":
    main()
