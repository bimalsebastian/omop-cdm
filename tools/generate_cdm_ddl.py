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


def is_true(v: str | None) -> bool:
    return (v or "").strip().upper() in ("TRUE", "YES")


# Liquid clustering keys: clinical tables cluster on person_id; large vocabulary tables on their lookup key.
VOCAB_CLUSTER_KEYS = {
    "concept": "concept_id",
    "concept_relationship": "concept_id_1",
    "concept_ancestor": "ancestor_concept_id",
    "concept_synonym": "concept_id",
    "drug_strength": "drug_concept_id",
    "source_to_concept_map": "source_code",
}


def primary_keys(tables) -> dict:
    """table -> single PK column, from the OHDSI isPrimaryKey flag."""
    pks = {}
    for t, fields in tables.items():
        cols = [f["cdmFieldName"].strip().lower() for f in fields if is_true(f.get("isPrimaryKey"))]
        if len(cols) == 1:
            pks[t] = cols[0]
    return pks


def foreign_keys(tables, pks) -> list:
    """(table, column, ref_table, ref_column) for FKs that point at a single-column PK."""
    out = []
    for t, fields in tables.items():
        for f in fields:
            if not is_true(f.get("isForeignKey")):
                continue
            ref_t = (f.get("fkTableName") or "").strip().lower()
            ref_c = (f.get("fkFieldName") or "").strip().lower()
            if pks.get(ref_t) == ref_c:
                out.append((t, f["cdmFieldName"].strip().lower(), ref_t, ref_c))
    return out


def _text(v: str | None) -> str:
    v = re.sub(r"\s+", " ", v or "").strip()
    return "" if v.upper() in ("NA", "N/A") else v


def column_comment(fld: dict) -> str:
    """OHDSI user guidance, then the OHDSI ETL convention, then the FK target, so the column comment says what
    the field means, how it should be populated and how it joins."""
    parts = []
    guidance, etl = _text(fld.get("userGuidance")), _text(fld.get("etlConventions"))
    if guidance:
        parts.append(guidance)
    if etl:
        parts.append(f"ETL convention: {etl}")
    if is_true(fld.get("isForeignKey")) and _text(fld.get("fkTableName")):
        ref = _text(fld.get("fkTableName")).upper()
        ref_col = _text(fld.get("fkFieldName")).lower()
        parts.append(f"Foreign key to {ref}.{ref_col}." if ref_col else f"Foreign key to {ref}.")
    return clean_comment(" ".join(parts))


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
    table_desc: dict[str, dict] = {}
    with table_csv.open(encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            table_desc[row["cdmTableName"].strip().lower()] = row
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


def create_table_sql(table: str, fields: list[dict], description: str, pk_col: str | None = None,
                     table_row: dict | None = None, category: str = "", cdm_version: str = "5.4") -> str:
    cols = []
    names = []
    for fld in fields:
        name = fld["cdmFieldName"].strip().strip('"').lower()
        names.append(name)
        comment = column_comment(fld)
        col = f"  {name} {delta_type(fld['cdmDatatype'])}"
        if name == pk_col:
            col += " NOT NULL"
        if comment:
            col += f" COMMENT '{comment}'"
        cols.append(col)
    sql = f"CREATE OR REPLACE TABLE {table.upper()} (\n" + ",\n".join(cols) + "\n) USING DELTA"
    cluster_key = "person_id" if "person_id" in names else VOCAB_CLUSTER_KEYS.get(table)
    if cluster_key:
        sql += f"\nCLUSTER BY ({cluster_key})"
    table_row = table_row or {}
    tcomment = clean_comment(" ".join(x for x in (_text(description), _text(table_row.get("userGuidance"))) if x))
    if tcomment:
        sql += f"\nCOMMENT '{tcomment}'"
    props = {
        "omop.cdm_version": cdm_version,
        "omop.table_category": category,
        "omop.ohdsi_doc_url": f"https://ohdsi.github.io/CommonDataModel/cdm{cdm_version.replace('.', '')}.html#{table}",
    }
    etl = _text(table_row.get("etlConventions"))
    if etl:
        props["omop.ohdsi.etl_conventions"] = etl[:2000]
    sql += "\nTBLPROPERTIES (\n" + ",\n".join(
        f"  '{k}' = '{v.replace(chr(92), chr(92) * 2).replace(chr(39), chr(92) + chr(39))}'" for k, v in props.items()
    ) + "\n)"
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
    cells.append("-- MAGIC %run ./_config")
    cells.append(
        python_cell(
            [
                "# (Re)create the CDM schema. All CDM tables are Unity Catalog managed Delta tables.",
                "spark.sql(f\"USE CATALOG {fq(catalog)}\")",
                "spark.sql(f\"DROP SCHEMA IF EXISTS {fq(catalog, cdm_schema)} CASCADE\")",
                "spark.sql(",
                f"    f\"CREATE SCHEMA {{fq(catalog, cdm_schema)}} COMMENT 'OMOP Common Data Model v{cdm_version} (OHDSI). "
                "Standardized vocabularies and clinical data, generated from the OHDSI specification.'\"",
                ")",
                "spark.sql(f\"USE SCHEMA {fq(cdm_schema)}\")",
                "print(f\"Creating OMOP CDM tables in {catalog}.{cdm_schema}\")",
            ],
            title="create the CDM schema",
        )
    )
    cells.append(md([f"## Create OMOP CDM v{cdm_version} tables"]))

    pks = primary_keys(tables)
    fks = foreign_keys(tables, pks)
    for cat, ts in CATEGORIES.items():
        cells.append(md([f"### {cat}"]))
        for t in ts:
            cells.append(md([f"#### {t.upper()}", f"[OHDSI documentation]({anchor_base}#{t})"]))
            row = table_desc.get(t, {})
            cells.append(create_table_sql(t, tables[t], row.get("tableDescription", ""), pks.get(t), row, cat, cdm_version))

    cells.append(
        md(
            [
                "## Primary and foreign keys (informational)",
                f"Unity Catalog informational constraints for the {len(pks)} primary keys and {len(fks)} foreign keys in the "
                "OHDSI specification. They are not enforced (except NOT NULL on primary key columns), but they document the "
                "join paths for SQL editors, BI tools, Genie and other AI tools.",
            ]
        )
    )
    cells.append(
        "\n".join(
            f"ALTER TABLE {t.upper()} ADD CONSTRAINT pk_{t} PRIMARY KEY ({c});" for t, c in sorted(pks.items())
        )
    )
    by_table: "OrderedDict[str, list]" = OrderedDict()
    for t, c, rt, rc in fks:
        by_table.setdefault(t, []).append((c, rt, rc))
    for t, items in by_table.items():
        cells.append(
            "\n".join(
                f"ALTER TABLE {t.upper()} ADD CONSTRAINT fk_{t}_{c} FOREIGN KEY ({c}) REFERENCES {rt.upper()} ({rc});"
                for c, rt, rc in items
            )
        )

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
