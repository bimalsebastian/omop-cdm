# Databricks notebook source
# MAGIC %md
# MAGIC You may find this series of notebooks at https://github.com/databricks-industry-solutions/omop-cdm. For more information about this solution accelerator, visit https://www.databricks.com/blog/2021/07/19/unlocking-the-power-of-health-data-with-a-modern-data-lakehouse.html.

# COMMAND ----------

# MAGIC %md
# MAGIC # Genie space over the OMOP CDM
# MAGIC Creates (or updates) a Genie space that uses the context written by the pipeline: OHDSI table and column comments, primary and foreign keys, metric views, tags and the data dictionary. Join specifications are generated from the OHDSI foreign keys, and the instructions encode OMOP conventions (standard concepts, concept hierarchies, person-level counts).
# MAGIC
# MAGIC The space id is stored in `<meta_schema>.genie_space` so re-runs update the same space instead of creating a new one. Set `create_genie_space` to `false` to skip this step.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.dropdown("create_genie_space", "true", ["true", "false"], "10 create_genie_space")
dbutils.widgets.text("genie_warehouse_id", "", "11 genie_warehouse_id")
dbutils.widgets.text("genie_title", "OMOP CDM v5.4 (Synthea synthetic data)", "12 genie_title")
dbutils.widgets.text("source_profile", "meta/source_profiles/synthea.json", "13 source_profile")
if dbutils.widgets.get("create_genie_space") != "true":
    dbutils.notebook.exit("skipped")

# COMMAND ----------

import csv
import json
import os
from uuid import uuid4

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
warehouse_id = dbutils.widgets.get("genie_warehouse_id").strip()
if not warehouse_id:
    candidates = [wh for wh in w.warehouses.list() if wh.enable_serverless_compute]
    assert candidates, "No serverless SQL warehouse found; set genie_warehouse_id"
    warehouse_id = candidates[0].id
title = dbutils.widgets.get("genie_title").strip()
me = w.current_user.me().user_name
parent_path = f"/Workspace/Users/{me}/omop-cdm"
w.workspace.mkdirs(parent_path)

T = lambda t: f"{catalog}.{cdm_schema}.{t}"
M = lambda t: f"{catalog}.{meta_schema}.{t}"
ID = lambda: uuid4().hex

CORE_TABLES = ["person", "observation_period", "visit_occurrence", "condition_occurrence", "drug_exposure",
               "procedure_occurrence", "measurement", "condition_era", "drug_era", "episode", "episode_event",
               "concept", "concept_ancestor"]
METRIC_VIEWS = [M("mv_patient_population"), M("mv_condition_occurrence"), M("mv_source_code_mapping_coverage")]
METRIC_VIEWS = [mv for mv in METRIC_VIEWS if spark.catalog.tableExists(mv)]

# Join specs from the OHDSI foreign keys between the included tables (primary concept joins only for CONCEPT)
import io
fields = list(csv.DictReader(io.StringIO(read_repo_file(f"tools/ohdsi_cdm_v{CDM_VERSION}/OMOP_CDMv{CDM_VERSION}_Field_Level.csv"))))
PRIMARY_CONCEPT = {"visit_occurrence": "visit_concept_id", "condition_occurrence": "condition_concept_id",
                   "drug_exposure": "drug_concept_id", "procedure_occurrence": "procedure_concept_id",
                   "measurement": "measurement_concept_id", "condition_era": "condition_concept_id",
                   "drug_era": "drug_concept_id", "person": "gender_concept_id", "episode": "episode_object_concept_id"}
join_specs = []
for r in fields:
    t, c = r["cdmTableName"].strip().lower(), r["cdmFieldName"].strip().lower()
    rt, rc = (r["fkTableName"] or "").strip().lower(), (r["fkFieldName"] or "").strip().lower()
    if (r["isForeignKey"] or "").upper() != "TRUE" or t not in CORE_TABLES or rt not in CORE_TABLES or rt == t:
        continue
    if rt == "concept" and PRIMARY_CONCEPT.get(t) != c:
        continue
    if rt not in ("person", "visit_occurrence", "concept", "episode"):
        continue
    join_specs.append({
        "id": ID(),
        "left": {"identifier": T(t), "alias": t},
        "right": {"identifier": T(rt), "alias": rt},
        "sql": [f"`{t}`.`{c}` = `{rt}`.`{rc}`", "--rt=FROM_RELATIONSHIP_TYPE_MANY_TO_ONE--"],
    })

INSTRUCTIONS = f"""This space answers questions about patients and their clinical history in an OMOP Common Data Model v{CDM_VERSION} database (synthetic Synthea data).
- Clinical facts are coded with OMOP standard concept ids. To show names, join the *_concept_id column to concept.concept_id and use concept.concept_name.
- When a user asks about a disease, drug or procedure class (for example "diabetes" or "statins"), include descendants: filter *_concept_id IN (SELECT descendant_concept_id FROM concept_ancestor WHERE ancestor_concept_id = <concept>).
- Find concept ids by searching concept.concept_name with ILIKE and standard_concept = 'S' in the right domain_id (Condition, Drug, Procedure, Measurement, Visit).
- Count patients with COUNT(DISTINCT person_id), never COUNT(*), unless the user asks for records or events.
- A *_concept_id of 0 means the source code was not mapped to a standard concept.
- Age at an event = year(event date) - person.year_of_birth. Visits: 9201 inpatient, 9202 outpatient, 9203 emergency room.
- Prefer the metric views (mv_patient_population, mv_condition_occurrence) for patient population and condition prevalence questions.
- Mapping coverage and the unmapped code worklist are in {catalog}.{meta_schema}.source_code_mapping_coverage and unmapped_source_codes.
- Oncology (CDM v5.4 EPISODE): episode_concept_id 32528 = disease episode (one per person and cancer site; episode_object_concept_id = site concept, episode_source_value = site label); 32531 = treatment regimen (episode_source_value = ingredients, episode_number = line of therapy, episode_parent_id = the disease episode). These episode concepts may be missing from older vocabularies, so use the ids and source values rather than joining their names.
- Source values keep the original source wording, for example Japanese disease or drug names after ' | ' in condition_source_value and drug_source_value. Users may ask in Japanese: match Japanese terms with ILIKE on the source value, or map them to the standard concept and answer with the standard English name as well.
- State the filters and concept ids used in every answer."""

EXAMPLES = [
    ("How many patients are there by gender?",
     f"SELECT c.concept_name AS gender, COUNT(DISTINCT p.person_id) AS patients\nFROM {T('person')} p\nJOIN {T('concept')} c ON p.gender_concept_id = c.concept_id\nGROUP BY c.concept_name\nORDER BY patients DESC"),
    ("How many patients have type 2 diabetes, including all subtypes?",
     f"SELECT COUNT(DISTINCT co.person_id) AS patients\nFROM {T('condition_occurrence')} co\nWHERE co.condition_concept_id IN (\n  SELECT descendant_concept_id FROM {T('concept_ancestor')} WHERE ancestor_concept_id = 201826 -- Type 2 diabetes mellitus\n)"),
    ("What are the 10 most common conditions by number of patients?",
     f"SELECT c.concept_name AS condition, COUNT(DISTINCT co.person_id) AS patients\nFROM {T('condition_occurrence')} co\nJOIN {T('concept')} c ON co.condition_concept_id = c.concept_id\nWHERE co.condition_concept_id <> 0\nGROUP BY c.concept_name\nORDER BY patients DESC\nLIMIT 10"),
    ("How many emergency room visits were there per year?",
     f"SELECT year(visit_start_date) AS year, COUNT(*) AS er_visits, COUNT(DISTINCT person_id) AS patients\nFROM {T('visit_occurrence')}\nWHERE visit_concept_id = 9203\nGROUP BY year(visit_start_date)\nORDER BY year"),
    ("Which first-line treatment regimens did lung cancer patients receive?",
     f"SELECT r.episode_source_value AS first_line_regimen, COUNT(DISTINCT r.person_id) AS patients\nFROM {T('episode')} r\nJOIN {T('episode')} d ON d.episode_id = r.episode_parent_id\nWHERE r.episode_concept_id = 32531 AND r.episode_number = 1 AND d.episode_source_value = 'Lung cancer'\nGROUP BY r.episode_source_value\nORDER BY patients DESC"),
    ("What share of source records is mapped to a standard concept, by vocabulary?",
     f"SELECT source_table, source_vocabulary_id, records, records_with_standard_concept, standard_concept_pct, unmapped_codes\nFROM {M('source_code_mapping_coverage')}\nORDER BY standard_concept_pct"),
]

# Source-specific curation from the source profile (for example Japanese source-value search rules)
profile = json.loads(read_repo_file(dbutils.widgets.get("source_profile").strip()))
profile_genie = profile.get("genie", {})
if profile_genie.get("instructions"):
    INSTRUCTIONS += "\n- " + profile_genie["instructions"]
for ex in profile_genie.get("examples", []):
    EXAMPLES.append((ex["question"], ex["sql"].replace("{cdm}", f"{catalog}.{cdm_schema}")))

serialized = {
    "version": 2,
    "config": {"sample_questions": [{"id": ID(), "question": [q]} for q, _ in EXAMPLES[:4]]},
    "data_sources": {"tables": sorted(
        [{"identifier": T(t)} for t in CORE_TABLES] + [{"identifier": mv} for mv in METRIC_VIEWS]
        + ([{"identifier": M("source_code_mapping_coverage")}] if spark.catalog.tableExists(M("source_code_mapping_coverage")) else []),
        key=lambda x: x["identifier"])},
    "instructions": {
        "text_instructions": [{"id": ID(), "content": [INSTRUCTIONS]}],
        "example_question_sqls": [{"id": ID(), "question": [q], "sql": sql.splitlines(keepends=True)} for q, sql in EXAMPLES],
        "join_specs": join_specs,
    },
}
# The Genie API requires every list of id-bearing items to be sorted by id
for container, key in ((serialized["config"], "sample_questions"), (serialized["instructions"], "text_instructions"),
                       (serialized["instructions"], "example_question_sqls"), (serialized["instructions"], "join_specs")):
    container[key] = sorted(container[key], key=lambda item: item["id"])
print(f"{len(serialized['data_sources']['tables'])} data sources, {len(join_specs)} join specs, {len(EXAMPLES)} example SQLs")

# COMMAND ----------

# DBTITLE 1,create or update the space
registry = fq(catalog, meta_schema, "genie_space")
existing_id = None
if spark.catalog.tableExists(f"{catalog}.{meta_schema}.genie_space"):
    rows = spark.table(registry).where(f"title = '{title}'").orderBy("updated_at", ascending=False).limit(1).collect()
    existing_id = rows[0]["space_id"] if rows else None

payload = {"title": title, "description": "OMOP CDM v5.4 on Databricks: patients, visits, conditions, drugs, procedures and measurements, with OMOP vocabulary. Built by the OMOP solution accelerator.",
           "warehouse_id": warehouse_id, "serialized_space": json.dumps(serialized)}
space_id = None
if existing_id:
    try:
        w.api_client.do("PATCH", f"/api/2.0/genie/spaces/{existing_id}", body=payload)
        space_id = existing_id
        print(f"Updated Genie space {space_id}")
    except Exception as e:
        print(f"Could not update {existing_id} ({str(e)[:200]}); creating a new space")
if not space_id:
    resp = w.api_client.do("POST", "/api/2.0/genie/spaces", body={**payload, "parent_path": parent_path})
    space_id = resp["space_id"]
    print(f"Created Genie space {space_id}")

check = w.api_client.do("GET", f"/api/2.0/genie/spaces/{space_id}", query={"include_serialized_space": "true"})
stored = json.loads(check["serialized_space"])
print(f"Stored: {len(stored['data_sources']['tables'])} tables, {len(stored.get('instructions', {}).get('join_specs', []))} joins, "
      f"{len(stored.get('instructions', {}).get('example_question_sqls', []))} example SQLs")

from datetime import datetime, timezone
spark.createDataFrame([(title, space_id, warehouse_id, datetime.now(timezone.utc))],
                      "title string, space_id string, warehouse_id string, updated_at timestamp") \
    .write.mode("append").saveAsTable(registry)
host = w.config.host.rstrip("/")
displayHTML(f'<a href="{host}/genie/rooms/{space_id}" target="_blank">Open the Genie space: {title}</a>')

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2021].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).
