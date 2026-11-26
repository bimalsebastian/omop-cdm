#!/usr/bin/env python3
"""Generate the OMOP CDM DDL notebook (Databricks SQL source format) from the OHDSI spec CSVs.

The output notebook creates every CDM table as a Delta table, with table and column
comments taken from the OHDSI specification, so the CDM carries its own documentation
into Unity Catalog / Genie.

Usage:
    python3 tools/generate_cdm_ddl.py                       # CDM v5.4 -> 2-omop54-cdm-setup.sql
    python3 tools/generate_cdm_ddl.py --spec-dir tools/ohdsi_cdm_v5.5 --cdm-version 5.5 \
        --out 2-omop55-cdm-setup.sql

Only the Python standard library is used.
"""

from __future__ import annotations

import argparse
import csv
import re
from collections import OrderedDict
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

# Notebook sections, in display order. Every table in the spec must appear exactly once.
CATEGORIES: "OrderedDict[str, list[str]]" = OrderedDict(
    [
        (
            "Standardized vocabularies",
            [
                "concept",
                "vocabulary",
                "domain",
                "concept_class",
                "concept_relationship",
                "relationship",
                "concept_synonym",
                "concept_ancestor",
                "source_to_concept_map",
                "drug_strength",
            ],
        ),
        ("Standardized metadata", ["cdm_source", "metadata"]),
        (
            "Standardized clinical data",
            [
                "person",
                "observation_period",
                "visit_occurrence",
                "visit_detail",
                "condition_occurrence",
                "drug_exposure",
                "procedure_occurrence",
                "device_exposure",
                "measurement",
                "observation",
                "death",
                "note",
                "note_nlp",
                "specimen",
                "fact_relationship",
            ],
        ),
        ("Standardized health system", ["location", "care_site", "provider"]),
        ("Standardized health economics", ["payer_plan_period", "cost"]),
        (
            "Standardized derived elements",
            ["condition_era", "drug_era", "dose_era", "episode", "episode_event"],
        ),
        ("Cohort tables", ["cohort", "cohort_definition"]),
    ]
)

# OHDSI datatype -> Delta type. Integers are widened to LONG (BIGINT), matching the
# accelerator's existing convention and OHDSI's advice for large identifier ranges.
COMMENT_MAX_CHARS = 1000


def delta_type(ohdsi_type: str) -> str:
    t = ohdsi_type.strip().lower()
    if t in ("integer", "bigint"):
        return "LONG"
    if t == "float":
        return "DOUBLE"
    if t == "date":
        return "DATE"
    if t == "datetime":
        return "TIMESTAMP"
    if t.startswith("varchar"):
        return "STRING"
    raise ValueError(f"Unmapped OHDSI datatype: {ohdsi_type!r}")


def clean_comment(text: str | None) -> str:
    if not text:
        return ""
    text = re.sub(r"\s+", " ", text).strip()
    if text.upper() in ("NA", "N/A"):
        return ""
    if len(text) > COMMENT_MAX_CHARS:
        text = text[: COMMENT_MAX_CHARS - 3].rstrip() + "..."
    # Spark SQL string literal escaping
    return text.replace("\\", "\\\\").replace("'", "\\'")


def load_spec(spec_dir: Path, cdm_version: str):
    field_csv = spec_dir / f"OMOP_CDMv{cdm_version}_Field_Level.csv"
    table_csv = spec_dir / f"OMOP_CDMv{cdm_version}_Table_Level.csv"
    tables: "OrderedDict[str, list[dict]]" = OrderedDict()
    with field_csv.open(encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            tables.setdefault(row["cdmTableName"].strip().lower(), []).append(row)
    table_desc: dict[str, str] = {}
    with table_csv.open(encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            table_desc[row["cdmTableName"].strip().lower()] = row.get("tableDescription", "")
    return tables, table_desc


def md(lines: list[str]) -> str:
    return "\n".join(["-- MAGIC %md"] + [f"-- MAGIC {l}".rstrip() for l in lines])


def python_cell(lines: list[str], title: str | None = None) -> str:
    out = []
    if title:
        out.append(f"-- DBTITLE 1,{title}")
    out.append("-- MAGIC %python")
    out += [f"-- MAGIC {l}".rstrip() for l in lines]
    return "\n".join(out)


def create_table_sql(table: str, fields: list[dict], description: str) -> str:
    cols = []
    for fld in fields:
        name = fld["cdmFieldName"].strip().strip('"').lower()
        comment = clean_comment(fld.get("userGuidance"))
        col = f"  {name} {delta_type(fld['cdmDatatype'])}"
        if comment:
            col += f" COMMENT '{comment}'"
        cols.append(col)
    sql = f"CREATE OR REPLACE TABLE {table.upper()} (\n" + ",\n".join(cols) + "\n) USING DELTA"
    tcomment = clean_comment(description)
    if tcomment:
        sql += f"\nCOMMENT '{tcomment}'"
    return sql + ";"


def build_notebook(tables, table_desc, cdm_version: str, spec_ref: str) -> str:
    categorised = [t for ts in CATEGORIES.values() for t in ts]
    missing = [t for t in tables if t not in categorised]
    extra = [t for t in categorised if t not in tables]
    if missing or extra:
        raise SystemExit(f"Category map out of sync with spec. missing={missing} extra={extra}")

    version_tag = "OMOP" + cdm_version.replace(".", "")
    anchor_base = f"https://ohdsi.github.io/CommonDataModel/cdm{cdm_version.replace('.', '')}.html"
    sep = "\n\n-- COMMAND ----------\n\n"
    cells: list[str] = []

    cells.append(
        md(
            [
                "You may find this series of notebooks at https://github.com/databricks-industry-solutions/omop-cdm. "
                "For more information about this solution accelerator, visit "
                "https://www.databricks.com/blog/2021/07/19/unlocking-the-power-of-health-data-with-a-modern-data-lakehouse.html.",
            ]
        )
    )
    group_lines = [
        f"- **{cat}:** {', '.join(t.upper() for t in ts)}" for cat, ts in CATEGORIES.items()
    ]
    cells.append(
        md(
            [
                f"# Create OMOP CDM v{cdm_version} Lakehouse",
                f"This notebook contains DDLs for the OMOP CDM v{cdm_version} tables, as described "
                f"[here]({anchor_base}).",
                "",
                "<img src=\"https://ohdsi.github.io/TheBookOfOhdsi/images/CommonDataModel/cdmDiagram.png\" width=30%\\>",
                "",
                f"**Generated file. Do not edit by hand.** It is produced by `tools/generate_cdm_ddl.py` from the "
                f"OHDSI specification ({spec_ref}). Table and column comments come from the OHDSI "
                "table descriptions and user guidance, so the CDM documents itself in the catalog.",
                "",
                "The tables are grouped as follows:",
                "",
                *group_lines,
            ]
        )
    )
    cells.append(
        python_cell(
            [
                "import json",
                "",
                "project_name='omop-cdm-100K'",
                f'omop_version="{version_tag}"',
                "",
                "with open(f'/tmp/{project_name}_configs.json','r') as f:",
                "    paths = json.load(f)",
                "    base_path = paths['base_path']",
                "    delta_path = paths['delta_path']",
                "",
                "delta_bronze_path = f'{delta_path}/bronze'",
                "delta_silver_path = f'{delta_path}/silver/{omop_version}'",
                "",
                'print(f"{omop_version} database tables will be stored in {delta_silver_path}")',
            ],
            title="initial configurations",
        )
    )
    cells.append(
        "-- DBTITLE 0,Drop Existing Database\n"
        + "\n".join(
            [
                "-- MAGIC %python",
                '-- MAGIC sql(f"DROP DATABASE IF EXISTS {omop_version} CASCADE;")',
                "-- MAGIC sql(f\"CREATE DATABASE IF NOT EXISTS {omop_version} LOCATION '{delta_silver_path}'\")",
                '-- MAGIC sql(f"USE {omop_version};")',
            ]
        )
    )
    cells.append(md([f"## Create OMOP CDM v{cdm_version} tables"]))

    for cat, ts in CATEGORIES.items():
        cells.append(md([f"### {cat}"]))
        for t in ts:
            cells.append(md([f"#### {t.upper()}", f"[OHDSI documentation]({anchor_base}#{t})"]))
            cells.append(create_table_sql(t, tables[t], table_desc.get(t, "")))

    meta_cols = [f["cdmFieldName"].strip().lower() for f in tables["metadata"]]
    expected_meta = [
        "metadata_id",
        "metadata_concept_id",
        "metadata_type_concept_id",
        "name",
        "value_as_string",
        "value_as_concept_id",
        "value_as_number",
        "metadata_date",
        "metadata_datetime",
    ]
    if meta_cols != expected_meta:
        raise SystemExit(f"METADATA columns changed in the spec, update the generator: {meta_cols}")

    cells.append(md([f"## Record the OMOP CDM version in METADATA"]))
    cells.append(
        "\n".join(
            [
                "-- Positional insert in CDM column order:",
                "-- metadata_id, metadata_concept_id, metadata_type_concept_id, name, value_as_string,",
                "-- value_as_concept_id, value_as_number, metadata_date, metadata_datetime",
                "INSERT INTO METADATA",
                "VALUES",
                "  (",
                "    1,",
                "    0,",
                "    0,",
                "    'OHDSI OMOP CDM Version',",
                f"    '{cdm_version}',",
                "    " + ("756265" if cdm_version == "5.4" else "0") + ", -- concept 756265 = OMOP CDM Version 5.4",
                "    NULL,",
                "    CURRENT_DATE(),",
                "    CURRENT_TIMESTAMP()",
                "  );",
            ]
        )
    )
    cells.append("SELECT\n  *\nFROM\n  METADATA;")
    cells.append(
        md(
            [
                "Copyright / License info of the notebook. Copyright Databricks, Inc. [2021].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).  All included or referenced third party libraries are subject to the licenses set forth below.",
                "",
                "|Library Name|Library License|Library License URL|Library Source URL| ",
                "| :-: | :-:| :-: | :-:|",
                "|Smolder |Apache-2.0 License| https://github.com/databrickslabs/smolder | https://github.com/databrickslabs/smolder/blob/master/LICENSE|",
                "|Synthea|Apache License 2.0|https://github.com/synthetichealth/synthea/blob/master/LICENSE| https://github.com/synthetichealth/synthea|",
                "| OHDSI/CommonDataModel| Apache License 2.0 | https://github.com/OHDSI/CommonDataModel/blob/main/DESCRIPTION | https://github.com/OHDSI/CommonDataModel |",
                "| OHDSI/ETL-Synthea| Apache License 2.0 | https://github.com/OHDSI/ETL-Synthea/blob/master/LICENSE | https://github.com/OHDSI/ETL-Synthea |",
                "|OHDSI/OMOP-Queries|||https://github.com/OHDSI/OMOP-Queries|",
                "|The Book of OHDSI | Creative Commons Zero v1.0 Universal license.|https://ohdsi.github.io/TheBookOfOhdsi/index.html#license|https://ohdsi.github.io/TheBookOfOhdsi/|",
            ]
        )
    )
    return "-- Databricks notebook source\n" + sep.join(cells) + "\n"


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cdm-version", default="5.4")
    ap.add_argument("--spec-dir", type=Path, default=REPO_ROOT / "tools" / "ohdsi_cdm_v5.4")
    ap.add_argument("--out", type=Path, default=REPO_ROOT / "2-omop54-cdm-setup.sql")
    ap.add_argument(
        "--spec-ref",
        default="OHDSI/CommonDataModel commit b90ae94, see tools/ohdsi_cdm_v5.4/SOURCE.md",
    )
    args = ap.parse_args()

    tables, table_desc = load_spec(args.spec_dir, args.cdm_version)
    nb = build_notebook(tables, table_desc, args.cdm_version, args.spec_ref)
    args.out.write_text(nb, encoding="utf-8")
    n_cols = sum(len(v) for v in tables.values())
    print(f"Wrote {args.out} ({len(tables)} tables, {n_cols} columns)")


if __name__ == "__main__":
    main()
