# Databricks notebook source
# MAGIC %md
# MAGIC You may find this series of notebooks at https://github.com/databricks-industry-solutions/omop-cdm. For more information about this solution accelerator, visit https://www.databricks.com/blog/2021/07/19/unlocking-the-power-of-health-data-with-a-modern-data-lakehouse.html.

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL-contributed metadata and context
# MAGIC The OMOP tables are only as useful to analysts, Genie and other AI tools as the context that travels with them. `2-omop54-cdm-setup` already writes the **static** context from the OHDSI specification: table and column descriptions, ETL conventions, primary and foreign keys, and OHDSI table properties. This notebook adds the **run-time** context that only the pipeline knows, and writes it back into Unity Catalog:
# MAGIC
# MAGIC | Mechanism | What it records | Where |
# MAGIC |---|---|---|
# MAGIC | Table provenance | source tables, mapping logic, pipeline run id, load time | `TBLPROPERTIES omop.etl.*` and a short *In this catalog* note in the table comment |
# MAGIC | Live statistics | rows, persons, date range, % of records mapped to a standard concept, latest data quality status | `TBLPROPERTIES omop.stats.*`, `omop.mapping.*`, `omop.dq.*`; `meta_schema.table_profile` (history) |
# MAGIC | Tags | CDM version, table category, OMOP domain, populated flag, data origin; column roles and PHI risk | Unity Catalog table and column tags |
# MAGIC | Source context | what each source column means, its PHI risk and the OMOP field it maps to | bronze column comments and tags, from `meta/source_dictionaries/synthea.json` |
# MAGIC | Data dictionary | spec + profile (fill rate, distinct values) for every CDM column | `meta_schema.cdm_data_dictionary` |
# MAGIC | Mapping coverage | per source vocabulary: records, records with a standard concept, % | `meta_schema.source_code_mapping_coverage` |
# MAGIC | Mapping worklist | source codes without a standard concept, with record and person counts (small cells suppressed) | `meta_schema.unmapped_source_codes` |
# MAGIC | Working-table hygiene | ETL intermediate tables labelled as not part of the CDM | comment and `omop_artifact` tag |
# MAGIC | Semantic layer | certified measures for Genie and dashboards | metric views in `meta_schema` |
# MAGIC
# MAGIC Re-running the notebook is safe: comments, properties and tags are overwritten, and `table_profile` keeps one row per table per run.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.text("etl_run_id", "", "11 etl_run_id")
dbutils.widgets.dropdown("data_origin", "synthetic", ["synthetic", "real_world_data", "test"], "12 data_origin")
dbutils.widgets.text("source_dictionary", "meta/source_dictionaries/synthea.json", "13 source_dictionary")
etl_run_id = dbutils.widgets.get("etl_run_id").strip() or "interactive"
data_origin = dbutils.widgets.get("data_origin")
source_dictionary_file = dbutils.widgets.get("source_dictionary").strip()

# COMMAND ----------

import csv
import json
import os
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from pyspark.sql import functions as F

spark.sql(f"USE CATALOG {fq(catalog)}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fq(catalog, meta_schema)} COMMENT 'Metadata and context for the OMOP CDM: data dictionary, profiles, mapping coverage, mapping worklist and metric views. Written by the pipeline.'")
run_ts = datetime.now(timezone.utc)


def lit(s) -> str:
    """Spark SQL string literal."""
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _table_of(stmt):
    m = re.search(r"(?:ALTER TABLE|COMMENT ON TABLE)\s+((?:`[^`]+`\.?){3})", stmt)
    return m.group(1) if m else stmt


ALL_ERRORS = []


def run_sql_parallel(statements, workers=8, retries=4):
    """Run DDL statements in parallel across tables but sequentially per table.

    Comments, column comments and table properties are Delta metadata commits; running two of them on the
    same table at the same time makes one fail with a concurrent modification error, so statements for the
    same table are grouped and retried.
    """
    import time
    groups = {}
    for stmt in statements:
        groups.setdefault(_table_of(stmt), []).append(stmt)
    errors = []

    def _run_group(stmts):
        for stmt in stmts:
            for attempt in range(retries):
                try:
                    spark.sql(stmt)
                    break
                except Exception as e:
                    msg = str(e).splitlines()[0]
                    if attempt < retries - 1 and ("Concurrent" in msg or "conflict" in msg.lower()):
                        time.sleep(1 + attempt)
                        continue
                    errors.append((stmt[:160], msg[:200]))
                    break

    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(_run_group, groups.values()))
    ALL_ERRORS.extend(errors)
    return errors


# OHDSI specification (vendored with the repo)
import io
spec_dir = f"tools/ohdsi_cdm_v{CDM_VERSION}"
field_rows = list(csv.DictReader(io.StringIO(read_repo_file(f"{spec_dir}/OMOP_CDMv{CDM_VERSION}_Field_Level.csv"))))
table_rows = {r["cdmTableName"].strip().lower(): r for r in csv.DictReader(io.StringIO(read_repo_file(f"{spec_dir}/OMOP_CDMv{CDM_VERSION}_Table_Level.csv")))}
is_true = lambda v: (v or "").strip().upper() in ("TRUE", "YES")
spec = {}
for r in field_rows:
    spec.setdefault(r["cdmTableName"].strip().lower(), []).append(r)
print(f"OHDSI CDM v{CDM_VERSION} spec: {len(spec)} tables, {len(field_rows)} columns")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Provenance registry
# MAGIC What this pipeline did to populate each CDM table. For a vendor feed (for example a claims or EHR extract) this is where the mapping specification for each target table is recorded, so the *why* and *how* travel with the data.

# COMMAND ----------

ETL = "4-omop54-etl-synthea"
VOCAB = "3-omop-vocab-setup"
ETL_PROVENANCE = {
    "person": ("synthea_bronze.patients", ETL, "One row per Synthea patient with a known gender. Gender, race and ethnicity mapped to standard concepts with fixed code lists (8507/8532; 8527/8516/8515; 38003563)."),
    "observation_period": ("synthea_bronze.encounters", ETL, "One period per person, from the first encounter start to the last encounter stop (period type 32882)."),
    "visit_occurrence": ("synthea_bronze.encounters", ETL, "Encounters collapsed into visits as in OHDSI ETL-Synthea: inpatient 9201, emergency/urgent care 9203, ambulatory/wellness/outpatient 9202. Type 32827 (EHR encounter record)."),
    "condition_occurrence": ("synthea_bronze.conditions", ETL, "SNOMED CT diagnosis codes mapped to standard Condition concepts through source_to_standard_vocab_map. Codes without a standard mapping are not loaded (see the unmapped source code worklist). Type 32827."),
    "measurement": ("synthea_bronze.procedures, synthea_bronze.observations", ETL, "SNOMED procedures in the Measurement domain and LOINC observations mapped to standard concepts; numeric values via try_cast, units mapped to UCUM. Type 32827."),
    "procedure_occurrence": ("synthea_bronze.procedures", ETL, "SNOMED procedure codes mapped to standard Procedure concepts; procedure_end_date from Synthea STOP (new in CDM v5.4). Type 32827."),
    "drug_exposure": ("synthea_bronze.medications, synthea_bronze.immunizations, synthea_bronze.conditions", ETL, "RxNorm medications (type 32838, EHR prescription) and CVX immunizations (type 32827) mapped to standard Drug concepts."),
    "condition_era": ("condition_occurrence", ETL, "Derived with the OHDSI condition era logic (30-day persistence window)."),
    "drug_era": ("drug_exposure", ETL, "Derived with the OHDSI drug era logic at ingredient level (30-day gap)."),
    "cdm_source": ("pipeline", ETL, "Describes this CDM instance: CDM v5.4, vocabulary version, ETL reference."),
    "metadata": ("pipeline", "2-omop54-cdm-setup", "Records the OMOP CDM version (5.4, concept 756265)."),
    "cohort": ("cdm tables", "5-CHF-cohort-building", "Example cohorts (congestive heart failure target and ER visit outcome)."),
    "cohort_definition": ("cdm tables", "5-CHF-cohort-building", "Example cohort definitions including the SQL used to build them."),
}
VOCAB_TABLES = {"concept", "vocabulary", "domain", "concept_class", "concept_relationship", "relationship", "concept_synonym", "concept_ancestor", "drug_strength"}
for t in VOCAB_TABLES:
    ETL_PROVENANCE[t] = ("OMOP vocabulary files in the landing volume (Athena extract)", VOCAB, f"Loaded from the vocabulary CSV; rows that could not be parsed are listed in {dq_schema}.vocab_load_rejects.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Live statistics per CDM table

# COMMAND ----------

def main_date_col(table):
    names = [r["cdmFieldName"].strip().lower() for r in spec[table]]
    for suffix in ("_start_date", "_date"):
        c = next((n for n in names if n.endswith(suffix) and not n.endswith("_end_date")), None)
        if c:
            return c
    return None


def primary_concept_col(table):
    prefix = (table_rows.get(table, {}).get("conceptPrefix") or "").strip().lower().rstrip("_")
    names = [r["cdmFieldName"].strip().lower() for r in spec[table]]
    return f"{prefix}_concept_id" if prefix and f"{prefix}_concept_id" in names else None


dq_status = {}
try:
    for r in spark.table(fq(catalog, dq_schema, "dq_latest")).groupBy("table_name").agg(
        F.max("run_ts").alias("run_ts"),
        F.sum(F.when((F.col("criticality") == "error") & (F.col("status") == "FAIL"), 1).otherwise(0)).alias("err"),
        F.sum(F.when((F.col("criticality") == "warn") & (F.col("status") == "FAIL"), 1).otherwise(0)).alias("warn"),
    ).collect():
        dq_status[r["table_name"]] = (r["run_ts"], int(r["err"]), int(r["warn"]))
except Exception as e:
    print(f"No data quality results found ({str(e).splitlines()[0][:120]}); DQ status will be 'not run'.")

stats = {}
for t in spec:
    full = fq(catalog, cdm_schema, t)
    names = [r["cdmFieldName"].strip().lower() for r in spec[t]]
    aggs = [F.count(F.lit(1)).alias("rows")]
    if "person_id" in names:
        aggs.append(F.countDistinct("person_id").alias("persons"))
    dcol = main_date_col(t)
    if dcol:
        aggs += [F.min(dcol).alias("dmin"), F.max(dcol).alias("dmax")]
    ccol = primary_concept_col(t)
    if ccol:
        aggs.append(F.sum(F.when(F.col(ccol) > 0, 1).otherwise(0)).alias("mapped"))
    r = spark.table(full).agg(*aggs).collect()[0].asDict()
    stats[t] = {**r, "date_col": dcol, "concept_col": ccol}

display(spark.createDataFrame(
    [(t, s["rows"], s.get("persons"), str(s.get("dmin") or ""), str(s.get("dmax") or "")) for t, s in stats.items()],
    "table string, rows long, persons long, date_min string, date_max string").orderBy(F.desc("rows")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Write provenance, statistics and data quality status back to the tables

# COMMAND ----------

current_comments = {
    r["table_name"]: r["comment"] or ""
    for r in spark.sql(f"SELECT table_name, comment FROM {fq(catalog, 'information_schema', 'tables')} WHERE table_schema = {lit(cdm_schema)}").collect()
}
NOTE_MARK = " | In this catalog:"
statements = []
profile_rows = []
for t, s in stats.items():
    src, notebook, logic = ETL_PROVENANCE.get(t, ("", "", ""))
    rows = int(s["rows"] or 0)
    persons = s.get("persons")
    pct = round(100.0 * s["mapped"] / rows, 2) if s.get("concept_col") and rows else None
    dq_ts, dq_err, dq_warn = dq_status.get(t, (None, None, None))
    dq_text = "not run" if dq_err is None else ("PASS" if dq_err == 0 else "FAIL") + f" ({dq_err} error / {dq_warn} warning checks failing)"
    props = {
        "omop.etl.populated": str(rows > 0).lower(),
        "omop.etl.run_id": etl_run_id,
        "omop.etl.profiled_at": run_ts.isoformat(timespec="seconds"),
        "omop.etl.data_origin": data_origin,
        "omop.stats.row_count": str(rows),
    }
    if rows and src:
        props.update({"omop.etl.source": src, "omop.etl.notebook": notebook, "omop.etl.logic": logic})
    if persons is not None:
        props["omop.stats.person_count"] = str(persons)
    if s.get("dmin"):
        props.update({"omop.stats.date_column": s["date_col"], "omop.stats.date_min": str(s["dmin"]), "omop.stats.date_max": str(s["dmax"])})
    if pct is not None:
        props.update({"omop.mapping.concept_column": s["concept_col"], "omop.mapping.standard_concept_pct": str(pct)})
    if dq_err is not None:
        props.update({"omop.dq.status": "PASS" if dq_err == 0 else "FAIL", "omop.dq.failing_error_checks": str(dq_err),
                      "omop.dq.failing_warn_checks": str(dq_warn), "omop.dq.run_ts": str(dq_ts)})
    full = fq(catalog, cdm_schema, t)
    statements.append(f"ALTER TABLE {full} SET TBLPROPERTIES (" + ", ".join(f"{lit(k)} = {lit(v)}" for k, v in props.items()) + ")")

    base = current_comments.get(t, "").split(NOTE_MARK)[0].strip()
    if rows:
        note = f"{NOTE_MARK} populated by {notebook or 'the pipeline'} from {src or 'n/a'}. {logic} {rows:,} rows"
        note += f", {persons:,} persons" if persons is not None else ""
        note += f", {s['date_col']} {s['dmin']} to {s['dmax']}" if s.get("dmin") else ""
        note += f". {pct}% of records have a standard {s['concept_col']}" if pct is not None else ""
        note += f". Data quality: {dq_text}. Data origin: {data_origin}."
    else:
        note = f"{NOTE_MARK} not populated by this pipeline."
    statements.append(f"COMMENT ON TABLE {full} IS {lit((base[:1500] + note)[:3800])}")

    profile_rows.append((etl_run_id, run_ts, t, rows, persons, s.get("date_col"), str(s.get("dmin") or "") or None,
                         str(s.get("dmax") or "") or None, s.get("concept_col"), pct, None if dq_err is None else ("PASS" if dq_err == 0 else "FAIL")))

errors = run_sql_parallel(statements)
print(f"Applied {len(statements) - len(errors)}/{len(statements)} table comment/property statements")
for e in errors[:10]:
    print("  ERROR", e)

profile_table = fq(catalog, meta_schema, "table_profile")
spark.createDataFrame(
    profile_rows,
    "etl_run_id string, profiled_at timestamp, table_name string, row_count long, person_count long, date_column string, "
    "date_min string, date_max string, concept_column string, standard_concept_pct double, dq_status string",
).write.mode("append").option("mergeSchema", "true").saveAsTable(profile_table)
spark.sql(f"COMMENT ON TABLE {profile_table} IS 'Per-run profile of every OMOP CDM table: rows, persons, date range, standard concept coverage and data quality status. One row per table per pipeline run.'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Tags: table classification, column roles and PHI risk
# MAGIC Tags make the CDM searchable and governable: they drive discovery in Catalog Explorer, attribute-based access control (for example masking columns tagged `phi_risk`), and help AI tools tell keys, concepts and raw source values apart.

# COMMAND ----------

# Tag keys written by the pipeline. They are namespaced (omop_*) so they do not collide with an organisation's
# governed tags (tag policies restrict the allowed values of a key). To use your governed taxonomy instead,
# map a logical key to your governed tag key here, for example "phi_risk": "pii_class".
TAG_KEYS = {
    "cdm_version": "omop_cdm_version",
    "category": "omop_category",
    "domain": "omop_domain",
    "populated": "omop_populated",
    "data_origin": "omop_data_origin",
    "role": "omop_role",
    "phi_risk": "omop_phi_risk",
    "artifact": "omop_artifact",
    "layer": "omop_layer",
    "source_system": "omop_source_system",
}


def slug(s):
    return re.sub(r"[^a-z0-9]+", "_", s.lower()).strip("_")

# Category written by 2-omop54-cdm-setup as the 'omop.table_category' table property
CATEGORY = {}
for t in spec:
    rows = spark.sql(f"SHOW TBLPROPERTIES {fq(catalog, cdm_schema, t)} ('omop.table_category')").collect()
    CATEGORY[t] = rows[0]["value"] if rows and "does not have" not in str(rows[0]["value"]) else None

PHI_RISK = {
    ("person", "person_source_value"): "identifier",
    ("provider", "provider_source_value"): "identifier",
    ("provider", "npi"): "identifier",
    ("provider", "dea"): "identifier",
    ("location", "address_1"): "quasi_identifier",
    ("location", "address_2"): "quasi_identifier",
    ("location", "zip"): "quasi_identifier",
    ("location", "latitude"): "quasi_identifier",
    ("location", "longitude"): "quasi_identifier",
    ("person", "birth_datetime"): "quasi_identifier",
    ("death", "death_date"): "quasi_identifier",
    ("note", "note_text"): "free_text",
    ("note_nlp", "snippet"): "free_text",
    ("note_nlp", "lexical_variant"): "free_text",
}


def column_role(t, r):
    c = r["cdmFieldName"].strip().lower()
    if is_true(r["isPrimaryKey"]):
        return "primary_key"
    if c.endswith("_type_concept_id"):
        return "type_concept"
    if c.endswith("_source_concept_id"):
        return "source_concept"
    if c.endswith("_concept_id"):
        return "standard_concept"
    if c.endswith("_source_value"):
        return "source_value"
    if is_true(r["isForeignKey"]):
        return "foreign_key"
    return None


tag_statements = []
for t in spec:
    domain = (table_rows.get(t, {}).get("conceptPrefix") or "").strip().strip("_").lower()
    tags = {TAG_KEYS["cdm_version"]: CDM_VERSION, TAG_KEYS["populated"]: str(int(stats[t]["rows"] or 0) > 0).lower(),
            TAG_KEYS["data_origin"]: data_origin}
    if CATEGORY.get(t):
        tags[TAG_KEYS["category"]] = slug(CATEGORY[t])
    if domain and domain != "na":
        tags[TAG_KEYS["domain"]] = domain
    tag_statements.append(f"ALTER TABLE {fq(catalog, cdm_schema, t)} SET TAGS (" + ", ".join(f"{lit(k)} = {lit(v)}" for k, v in tags.items()) + ")")
    for r in spec[t]:
        c = r["cdmFieldName"].strip().lower()
        ctags = {}
        role = column_role(t, r)
        if role:
            ctags[TAG_KEYS["role"]] = role
        if (t, c) in PHI_RISK:
            ctags[TAG_KEYS["phi_risk"]] = PHI_RISK[(t, c)]
        elif role == "source_value":
            ctags[TAG_KEYS["phi_risk"]] = "source_code"
        if ctags:
            tag_statements.append(f"ALTER TABLE {fq(catalog, cdm_schema, t)} ALTER COLUMN `{c}` SET TAGS (" + ", ".join(f"{lit(k)} = {lit(v)}" for k, v in ctags.items()) + ")")

errors = run_sql_parallel(tag_statements)
print(f"Applied {len(tag_statements) - len(errors)}/{len(tag_statements)} tag statements")
for e in errors[:10]:
    print("  ERROR", e)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Working-table hygiene
# MAGIC The ETL leaves helper tables (visit grouping, vocabulary maps) in the CDM schema. They are labelled so that people and Genie do not mistake them for CDM tables.

# COMMAND ----------

HELPERS = {
    "source_to_standard_vocab_map": "Helper lookup built by 3-omop-vocab-setup from CONCEPT and CONCEPT_RELATIONSHIP: maps a source code and vocabulary to its standard concept ('Maps to'). Used by the ETL. Not an OMOP CDM table.",
    "source_to_source_vocab_map": "Helper lookup built by 3-omop-vocab-setup: maps a source code and vocabulary to its source concept_id. Used by the ETL. Not an OMOP CDM table.",
    "all_visits": "ETL working table (4-omop54-etl-synthea): Synthea encounters grouped into candidate visits. Not an OMOP CDM table.",
    "assign_all_visit_ids": "ETL working table (4-omop54-etl-synthea): encounter to visit id assignment. Not an OMOP CDM table.",
    "final_visit_ids": "ETL working table (4-omop54-etl-synthea): final encounter to visit_occurrence_id mapping. Not an OMOP CDM table.",
}
existing = {r["tableName"] for r in spark.sql(f"SHOW TABLES IN {fq(catalog, cdm_schema)}").collect() if not r["isTemporary"]}
hygiene = []
for t in sorted(existing - set(spec)):
    hygiene.append(f"COMMENT ON TABLE {fq(catalog, cdm_schema, t)} IS {lit(HELPERS.get(t, 'ETL working table. Not an OMOP CDM table.'))}")
    hygiene.append(f"ALTER TABLE {fq(catalog, cdm_schema, t)} SET TAGS ({lit(TAG_KEYS['artifact'])} = 'etl_intermediate', {lit(TAG_KEYS['cdm_version'])} = {lit(CDM_VERSION)})")
errors = run_sql_parallel(hygiene)
print(f"Labelled {len(existing - set(spec))} non-CDM tables in {cdm_schema}: {sorted(existing - set(spec))}; errors={len(errors)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Source context: bronze column descriptions, PHI risk and OMOP mapping lineage
# MAGIC For a vendor feed, load the vendor's data dictionary into a JSON file like `meta/source_dictionaries/synthea.json` (table description; per column: description, `phi_risk`, `maps_to`). The pipeline then documents the bronze tables and records where each source column lands in OMOP.

# COMMAND ----------

source_dict = json.loads(read_repo_file(source_dictionary_file))

src_statements = []
for t, tdef in source_dict["tables"].items():
    full = fq(catalog, bronze_schema, t)
    if not spark.catalog.tableExists(f"{catalog}.{bronze_schema}.{t}"):
        continue
    cols = {c.lower(): c for c in spark.table(full).columns}
    src_statements.append(f"COMMENT ON TABLE {full} IS {lit(tdef['description'] + ' Source: ' + source_dict['source_system'] + '.')}")
    src_statements.append(f"ALTER TABLE {full} SET TAGS ({lit(TAG_KEYS['layer'])} = 'bronze', {lit(TAG_KEYS['source_system'])} = 'synthea', {lit(TAG_KEYS['data_origin'])} = {lit(data_origin)})")
    for c, cdef in tdef["columns"].items():
        actual = cols.get(c.lower())
        if not actual:
            continue
        text = cdef["description"] + (f" Maps to OMOP {cdef['maps_to']}." if cdef.get("maps_to") else "")
        src_statements.append(f"ALTER TABLE {full} ALTER COLUMN `{actual}` COMMENT {lit(text)}")
        if cdef.get("phi_risk"):
            src_statements.append(f"ALTER TABLE {full} ALTER COLUMN `{actual}` SET TAGS ({lit(TAG_KEYS['phi_risk'])} = {lit(cdef['phi_risk'])})")
errors = run_sql_parallel(src_statements)
print(f"Applied {len(src_statements) - len(errors)}/{len(src_statements)} source-context statements")
for e in errors[:10]:
    print("  ERROR", e)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Data dictionary: specification plus profile

# COMMAND ----------

dict_rows = []
for t in spec:
    rows = int(stats[t]["rows"] or 0)
    prof = {}
    if rows:
        names = [r["cdmFieldName"].strip().lower() for r in spec[t]]
        agg = spark.table(fq(catalog, cdm_schema, t)).agg(
            *[F.count(F.col(f"`{c}`")).alias(f"nn__{c}") for c in names],
            *[F.approx_count_distinct(F.col(f"`{c}`")).alias(f"nd__{c}") for c in names],
        ).collect()[0].asDict()
        prof = {c: (agg[f"nn__{c}"], agg[f"nd__{c}"]) for c in names}
    for i, r in enumerate(spec[t], start=1):
        c = r["cdmFieldName"].strip().lower()
        nn, nd = prof.get(c, (None, None))
        dict_rows.append((
            t, c, i, r["cdmDatatype"], is_true(r["isRequired"]), is_true(r["isPrimaryKey"]),
            (r["fkTableName"] or "").strip().lower() or None, (r["fkFieldName"] or "").strip().lower() or None,
            column_role(t, r), PHI_RISK.get((t, c), "source_code" if column_role(t, r) == "source_value" else None),
            re.sub(r"\s+", " ", r["userGuidance"] or "").strip() or None, re.sub(r"\s+", " ", r["etlConventions"] or "").strip() or None,
            rows, None if nn is None else round(100.0 * nn / rows, 2), nd, run_ts,
        ))
dictionary = fq(catalog, meta_schema, "cdm_data_dictionary")
spark.createDataFrame(
    dict_rows,
    "table_name string, column_name string, ordinal int, ohdsi_datatype string, is_required boolean, is_primary_key boolean, "
    "fk_table string, fk_column string, omop_role string, phi_risk string, ohdsi_user_guidance string, ohdsi_etl_conventions string, "
    "table_rows long, fill_pct double, approx_distinct long, profiled_at timestamp",
).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(dictionary)
spark.sql(f"COMMENT ON TABLE {dictionary} IS 'OMOP CDM v{CDM_VERSION} data dictionary: OHDSI specification (guidance, ETL conventions, keys) joined with the latest profile of this catalog (fill rate, distinct values). One row per CDM column.'")
display(spark.table(dictionary).where("table_rows > 0 AND is_required AND fill_pct < 100"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Mapping coverage and the unmapped source code worklist
# MAGIC Computed from the **bronze** source, not the CDM: the ETL inner-joins to the standard concept map, so records whose code has no standard concept never reach the CDM tables. This is the *Detect* step of a mapping review loop: SMEs review distinct unmapped codes (not rows), approved mappings go into `SOURCE_TO_CONCEPT_MAP`, and the next run's coverage goes up. Person counts below 11 are suppressed.

# COMMAND ----------

SOURCE_CODE_MAPS = [
    # (bronze table, code column, description column, OMOP source vocabulary, target CDM tables)
    ("conditions", "CODE", "DESCRIPTION", "SNOMED", "condition_occurrence, drug_exposure"),
    ("procedures", "CODE", "DESCRIPTION", "SNOMED", "procedure_occurrence, measurement"),
    ("medications", "CODE", "DESCRIPTION", "RxNorm", "drug_exposure"),
    ("immunizations", "CODE", "DESCRIPTION", "CVX", "drug_exposure"),
    ("observations", "CODE", "DESCRIPTION", "LOINC", "measurement"),
]
stsvm = spark.table(fq(catalog, cdm_schema, "source_to_standard_vocab_map")).where(
    "target_standard_concept = 'S' AND (target_invalid_reason IS NULL OR target_invalid_reason = '')"
).select(F.col("source_code").cast("string").alias("code"), "source_vocabulary_id").distinct()

coverage, worklists = [], []
for table, code_col, desc_col, vocab, targets in SOURCE_CODE_MAPS:
    src = spark.table(fq(catalog, bronze_schema, table)).select(
        F.col(f"`{code_col}`").cast("string").alias("code"), F.col(f"`{desc_col}`").alias("description"), F.col("PATIENT").alias("patient"))
    mapped = stsvm.where(F.col("source_vocabulary_id") == vocab).select("code", F.lit(True).alias("has_standard"))
    joined = src.join(mapped, "code", "left")
    coverage.append(joined.agg(
        F.lit(table).alias("source_table"), F.lit(vocab).alias("source_vocabulary_id"), F.lit(targets).alias("target_tables"),
        F.countDistinct("code").alias("distinct_codes"),
        F.countDistinct(F.when(F.col("has_standard").isNull(), F.col("code"))).alias("unmapped_codes"),
        F.count(F.lit(1)).alias("records"),
        F.sum(F.when(F.col("has_standard"), 1).otherwise(0)).alias("records_with_standard_concept"),
    ))
    worklists.append(
        joined.where(F.col("has_standard").isNull()).groupBy("code").agg(
            F.first("description", ignorenulls=True).alias("source_description"),
            F.count(F.lit(1)).alias("n_records"), F.countDistinct("patient").alias("n_persons_raw"))
        .select(F.lit(table).alias("source_table"), F.lit(vocab).alias("source_vocabulary_id"), F.col("code").alias("source_code"),
                "source_description", "n_records",
                F.when(F.col("n_persons_raw") >= 11, F.col("n_persons_raw")).alias("n_persons"),
                (F.col("n_persons_raw") < 11).alias("small_cell_suppressed"))
    )

from functools import reduce
cov = reduce(lambda a, b: a.unionByName(b), coverage).withColumn(
    "standard_concept_pct", F.round(100.0 * F.col("records_with_standard_concept") / F.col("records"), 2)).withColumn("profiled_at", F.lit(run_ts))
cov_table = fq(catalog, meta_schema, "source_code_mapping_coverage")
cov.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(cov_table)
spark.sql(f"COMMENT ON TABLE {cov_table} IS 'Share of source records whose code has a standard OMOP concept, per source table and vocabulary, computed from the bronze source before the ETL drops unmapped records.'")

wl = reduce(lambda a, b: a.unionByName(b), worklists).withColumn("review_status", F.lit("open")).withColumn("detected_at", F.lit(run_ts))
wl_table = fq(catalog, meta_schema, "unmapped_source_codes")
wl.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(wl_table)
spark.sql(f"COMMENT ON TABLE {wl_table} IS 'Mapping worklist: distinct source codes with no standard OMOP concept, with record and person counts (person counts below 11 suppressed). Feed for the SME mapping review loop; approved mappings go to SOURCE_TO_CONCEPT_MAP.'")
display(spark.table(cov_table))
display(spark.table(wl_table).orderBy(F.desc("n_records")).limit(50))

# Source-side coverage per target CDM table. The loaded rows are ~100% mapped by construction, because
# unmapped records are dropped; this is the honest number to show next to them.
target_cov = {}
for r in spark.table(cov_table).collect():
    for target in [x.strip() for x in r["target_tables"].split(",")]:
        rec, mapped = target_cov.get(target, (0, 0))
        target_cov[target] = (rec + r["records"], mapped + r["records_with_standard_concept"])
comments_now = {r["table_name"]: r["comment"] or "" for r in spark.sql(
    f"SELECT table_name, comment FROM {fq(catalog, 'information_schema', 'tables')} WHERE table_schema = {lit(cdm_schema)}").collect()}
cov_statements = []
for target, (rec, mapped) in target_cov.items():
    pct = round(100.0 * mapped / rec, 2) if rec else None
    full = fq(catalog, cdm_schema, target)
    cov_statements.append(f"ALTER TABLE {full} SET TBLPROPERTIES ('omop.mapping.source_records' = {lit(rec)}, "
                          f"'omop.mapping.source_records_with_standard_concept' = {lit(mapped)}, 'omop.mapping.source_coverage_pct' = {lit(pct)})")
    note = (f" Source coverage: {pct}% of the {rec:,} source records feeding this table had a standard concept; "
            f"records with unmapped codes are not loaded and their codes are listed in {catalog}.{meta_schema}.unmapped_source_codes.")
    cov_statements.append(f"COMMENT ON TABLE {full} IS {lit((comments_now.get(target, '') + note)[:4000])}")
errors = run_sql_parallel(cov_statements)
print(f"Source coverage written to {len(target_cov)} CDM tables; errors={len(errors)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Semantic layer: metric views
# MAGIC Certified measures that Genie, AI/BI dashboards and SQL users share, defined once on top of the CDM.

# COMMAND ----------

C = lambda t: f"{catalog}.{cdm_schema}.{t}"
METRIC_VIEWS = {
    "mv_patient_population": (
        "Patient population of the OMOP CDM by gender, race and birth decade.",
        f"""
source: {C('person')}
joins:
  - name: gender
    source: {C('concept')}
    on: source.gender_concept_id = gender.concept_id
  - name: race
    source: {C('concept')}
    on: source.race_concept_id = race.concept_id
dimensions:
  - name: Gender
    expr: gender.concept_name
    synonyms: [sex]
  - name: Race
    expr: race.concept_name
  - name: Birth decade
    expr: FLOOR(source.year_of_birth / 10) * 10
measures:
  - name: Patients
    expr: COUNT(DISTINCT source.person_id)
    synonyms: [persons, people, subjects]
  - name: Average age
    expr: AVG(year(current_date()) - source.year_of_birth)
"""),
    "mv_condition_occurrence": (
        "Diagnosed conditions (standard concepts) with patient counts by year.",
        f"""
source: {C('condition_occurrence')}
joins:
  - name: condition
    source: {C('concept')}
    on: source.condition_concept_id = condition.concept_id
dimensions:
  - name: Condition
    expr: condition.concept_name
    synonyms: [diagnosis, disease]
  - name: Condition concept id
    expr: source.condition_concept_id
  - name: Year
    expr: year(source.condition_start_date)
measures:
  - name: Condition records
    expr: COUNT(1)
  - name: Patients with condition
    expr: COUNT(DISTINCT source.person_id)
    synonyms: [patients, persons]
"""),
    "mv_source_code_mapping_coverage": (
        "Standard concept mapping coverage of the source data, by source table and vocabulary.",
        f"""
source: {catalog}.{meta_schema}.source_code_mapping_coverage
dimensions:
  - name: Source table
    expr: source_table
  - name: Source vocabulary
    expr: source_vocabulary_id
measures:
  - name: Source records
    expr: SUM(records)
  - name: Records with standard concept
    expr: SUM(records_with_standard_concept)
  - name: Standard concept coverage pct
    expr: ROUND(100.0 * SUM(records_with_standard_concept) / SUM(records), 2)
    synonyms: [mapping coverage, mapped percentage]
  - name: Unmapped codes
    expr: SUM(unmapped_codes)
"""),
}

mv_results = []
for name, (comment, body) in METRIC_VIEWS.items():
    target = fq(catalog, meta_schema, name)
    created = None
    for version, yaml_body in (("1.1", f"version: 1.1\ncomment: {json.dumps(comment)}\n{body}"),
                               ("0.1", "version: 0.1\n" + re.sub(r"\n\s+synonyms: \[[^\]]*\]", "", body))):
        try:
            spark.sql(f"CREATE OR REPLACE VIEW {target} WITH METRICS LANGUAGE YAML AS $$\n{yaml_body}\n$$")
            created = version
            break
        except Exception as e:
            last_error = str(e).splitlines()[0][:300]
    if created == "0.1":
        spark.sql(f"COMMENT ON VIEW {target} IS {lit(comment)}")
    mv_results.append((name, created or "FAILED", None if created else last_error))
display(spark.createDataFrame(mv_results, "metric_view string, yaml_version string, error string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

display(spark.sql(f"""
SELECT 'CDM tables with comments' AS item, count_if(comment IS NOT NULL) AS value FROM {fq(catalog, 'information_schema', 'tables')} WHERE table_schema = {lit(cdm_schema)}
UNION ALL SELECT 'CDM columns with comments', count_if(comment IS NOT NULL) FROM {fq(catalog, 'information_schema', 'columns')} WHERE table_schema = {lit(cdm_schema)}
UNION ALL SELECT 'Primary/foreign key constraints', count(*) FROM {fq(catalog, 'information_schema', 'table_constraints')} WHERE constraint_schema = {lit(cdm_schema)}
UNION ALL SELECT 'Column tags', count(*) FROM {fq(catalog, 'information_schema', 'column_tags')} WHERE schema_name = {lit(cdm_schema)}
UNION ALL SELECT 'Table tags', count(*) FROM {fq(catalog, 'information_schema', 'table_tags')} WHERE schema_name = {lit(cdm_schema)}
UNION ALL SELECT 'Unmapped source codes (worklist)', count(*) FROM {wl_table}
"""))

# COMMAND ----------

# DBTITLE 1,fail if any metadata statement failed
if ALL_ERRORS:
    for e in ALL_ERRORS[:20]:
        print("ERROR", e)
    raise Exception(f"{len(ALL_ERRORS)} metadata statement(s) failed; context in Unity Catalog is incomplete")
print("All metadata statements applied.")

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2021].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source). OHDSI CDM specification: Apache License 2.0.
