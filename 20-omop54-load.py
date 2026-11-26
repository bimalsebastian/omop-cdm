# Databricks notebook source
# MAGIC %md
# MAGIC # Generic loader: stage SQL to OMOP CDM v5.4 through a STEM table
# MAGIC One loader for every source. A source contributes a **stage SQL** file (`sources/<source>/stage.sql`, named in its source profile) that says what each source record means in OMOP terms. This notebook does everything else, the same way for every feed:
# MAGIC
# MAGIC | Step | What happens | Output |
# MAGIC |---|---|---|
# MAGIC | 1. Stage | bronze tables exposed as `src_<table>` (append feeds: latest delivery only); the stage SQL defines `stage_person`, `stage_observation_period`, `stage_visit`, `stage_events_*` and optionally `stage_death`, `stage_source_to_concept_map`, `stage_cdm_source`; the contract is validated | temporary views |
# MAGIC | 2. Mappings | SME-approved mappings (`meta_schema.approved_mappings`, current release) plus source-derived mappings; approved wins | `SOURCE_TO_CONCEPT_MAP` |
# MAGIC | 3. Persistent ids | person and visit ids come from key maps that survive rebuilds; new source keys get new ids, known keys keep theirs. Event ids are a deterministic hash of the source event | `meta_schema.person_key_map`, `visit_key_map` |
# MAGIC | 4. Concepts | per distinct code: `SOURCE_TO_CONCEPT_MAP` first, then the vocabulary's `Maps to` (one source code can map to several standard concepts), `Maps to value`, UCUM units. Unmapped codes keep concept 0 | |
# MAGIC | 5. Domain routing | each event goes to the CDM table of its standard concept's domain (`meta/stem_routing.json`); unmapped events go to their `default_domain` | `stage_schema.stem` |
# MAGIC | 6. Merge | `MERGE` into the CDM: unchanged rows are not rewritten. `snapshot` feeds also delete rows that are no longer delivered; `append` feeds only upsert | CDM tables |
# MAGIC | 7. Accounting | mapping coverage and the unmapped-code worklist from the stem; reconciliation of staged versus loaded rows and merge counts; persons whose events changed (for era derivation) | `meta_schema.source_code_mapping_coverage`, `unmapped_source_codes`, `load_reconciliation`; `stage_schema.affected_persons` |
# MAGIC
# MAGIC `cdm_mode = rebuild` expects a freshly created CDM (2-omop54-cdm-setup + vocabulary); ids still come from the key maps, so they are the same as in the previous build. `cdm_mode = incremental` merges into the existing CDM. One CDM schema holds one source.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import json
import re
from datetime import datetime, timezone
from functools import reduce

from pyspark.sql import Window as W
from pyspark.sql import functions as F

dbutils.widgets.text("source_profile", "meta/source_profiles/synthea.json", "13 source_profile")
dbutils.widgets.text("etl_run_id", "", "11 etl_run_id")
dbutils.widgets.dropdown("cdm_mode", "rebuild", ["rebuild", "incremental"], "14 cdm_mode")
source_profile_file = dbutils.widgets.get("source_profile").strip()
etl_run_id = dbutils.widgets.get("etl_run_id").strip() or "interactive"
cdm_mode = dbutils.widgets.get("cdm_mode")

profile = json.loads(read_repo_file(source_profile_file))
src_dict = json.loads(read_repo_file(profile["source_dictionary"]))
routing = json.loads(read_repo_file("meta/stem_routing.json"))
source_system = profile["source_system_tag"]
load_mode = profile.get("load_mode", src_dict.get("ingest", {}).get("mode", "snapshot"))
assert load_mode in ("snapshot", "append"), load_mode
assert re.fullmatch(r"[A-Za-z0-9_]+", source_system), "source_system_tag must be alphanumeric/underscore"
run_ts = datetime.now(timezone.utc)
MAX_ID = 9223372036854775807

CDM = lambda t: fq(catalog, cdm_schema, t)
META = lambda t: fq(catalog, meta_schema, t)
STAGE = lambda t: fq(catalog, stage_schema, t)
spark.sql(f"USE CATALOG {fq(catalog)}")
for s in (meta_schema, stage_schema):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fq(catalog, s)}")
assert spark.catalog.tableExists(f"{catalog}.{cdm_schema}.person"), f"{catalog}.{cdm_schema} has no CDM tables: run with cdm_mode=rebuild first"

recon = []  # (entity, metric, n)


def metric(entity, name, n):
    recon.append((entity, name, None if n is None else int(n)))


def conform(df, table):
    """Select the CDM table's columns in order, cast to its types; columns the source does not supply are NULL."""
    return df.select(*[(F.col(f"`{f.name}`") if f.name in df.columns else F.lit(None)).cast(f.dataType).alias(f.name)
                       for f in spark.table(table).schema])


def hash_id(*cols):
    return (F.pmod(F.xxhash64(F.lit(source_system), *cols), F.lit(MAX_ID)) + F.lit(1)).cast("bigint")


def first_per_key(df, keys, order=None):
    """One row per key. Exact duplicates collapse; otherwise the row order is deterministic (by content)."""
    w = W.partitionBy(*keys).orderBy(*(order or []), F.xxhash64(*[F.col(f"`{c}`") for c in df.columns]))
    return df.withColumn("__rn", F.row_number().over(w)).where("__rn = 1").drop("__rn")


merges = []


def merge(table, df, keys, delete_missing):
    view = f"__merge_{table}"
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
    changed = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in df.columns if c not in keys) or "false"
    sql = (f"MERGE INTO {CDM(table)} t USING {view} s ON {on} "
           f"WHEN MATCHED AND ({changed}) THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    if delete_missing:
        sql += " WHEN NOT MATCHED BY SOURCE THEN DELETE"
    r = spark.sql(sql).first().asDict()
    ins, upd, dele = (int(r.get(k) or 0) for k in ("num_inserted_rows", "num_updated_rows", "num_deleted_rows"))
    merges.append((table, ins, upd, dele))
    for k, v in (("inserted", ins), ("updated", upd), ("deleted", dele)):
        metric(table, f"merge_{k}", v)
    print(f"MERGE {table:22s} inserted={ins:>10,} updated={upd:>10,} deleted={dele:>10,}")


print(f"Load {source_system} ({load_mode}, cdm_mode={cdm_mode}) -> {catalog}.{cdm_schema}; stage SQL {profile['stage_sql']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Stage: run the source's stage SQL and validate the contract

# COMMAND ----------

for t in src_dict["tables"]:
    df = spark.table(fq(catalog, bronze_schema, t))
    if load_mode == "append" and "_ingest_run_id" in df.columns:
        latest = df.select(F.max_by("_ingest_run_id", "_ingested_at")).first()[0]
        df = df.where(F.col("_ingest_run_id") == latest)
    df.createOrReplaceTempView(f"src_{t}")

stage_text = read_repo_file(profile["stage_sql"])
body = "\n".join(l for l in stage_text.splitlines() if not l.lstrip().startswith("--"))
for k, v in {"{cdm}": fq(catalog, cdm_schema), "{meta}": fq(catalog, meta_schema),
             "{stage}": fq(catalog, stage_schema), "{bronze}": fq(catalog, bronze_schema)}.items():
    body = body.replace(k, v)
for stmt in [s.strip() for s in re.split(r";\s*(?:\n|$)", body) if s.strip()]:
    spark.sql(stmt)
views = re.findall(r"CREATE\s+OR\s+REPLACE\s+TEMP(?:ORARY)?\s+VIEW\s+(\w+)", body, re.I)

contract = json.loads(read_repo_file("sources/contract.json"))
CONTRACT = {v: d["required_columns"] for v, d in contract["views"].items() if d["required"]}
OPTIONAL = {v: d["required_columns"] for v, d in contract["views"].items() if not d["required"]}
EVENT_COLUMNS = {c: d["type"] for c, d in contract["event_columns"].items()}
EVENT_REQUIRED = [c for c, d in contract["event_columns"].items() if d.get("required")]
event_views = [v for v in views if v.startswith(contract["event_view_prefix"])]

problems = [f"missing view {v}" for v in CONTRACT if v not in views]
if not event_views:
    problems.append("no stage_events_* views")
for v, req in list(CONTRACT.items()) + [(k, r) for k, r in OPTIONAL.items() if k in views]:
    if v in views:
        cols = spark.table(v).columns
        problems += [f"{v}: missing column {c}" for c in req if c not in cols]
for v in event_views:
    cols = spark.table(v).columns
    problems += [f"{v}: missing column {c}" for c in EVENT_REQUIRED if c not in cols]
    problems += [f"{v}: unknown column {c} (allowed: see sources/README.md)" for c in cols if c not in EVENT_COLUMNS]
assert not problems, "Stage SQL does not meet the contract:\n  " + "\n  ".join(problems)
print(f"Stage views: {views}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. SOURCE_TO_CONCEPT_MAP: approved mappings, then source-derived mappings

# COMMAND ----------

stcm_table = CDM("source_to_concept_map")
stcm_cols = spark.table(stcm_table).columns
parts, release_id = [], None
if spark.catalog.tableExists(f"{catalog}.{meta_schema}.approved_mappings"):
    approved = spark.table(META("approved_mappings"))
    release_id = approved.agg(F.max("release_id")).first()[0]
    parts.append(conform(approved, stcm_table))
if "stage_source_to_concept_map" in views:
    derived = conform(spark.table("stage_source_to_concept_map"), stcm_table)
    if parts:
        derived = derived.join(parts[0].select("source_vocabulary_id", "source_code").distinct(),
                               ["source_vocabulary_id", "source_code"], "left_anti")
    parts.append(conform(derived, stcm_table))
effective = reduce(lambda a, b: a.unionByName(b), parts) if parts else spark.createDataFrame([], spark.table(stcm_table).schema)
effective.write.insertInto(stcm_table, overwrite=True)
spark.sql(f"ALTER TABLE {stcm_table} SET TBLPROPERTIES ('omop.mapping.release' = '{release_id or 'none'}')")
n_stcm = spark.table(stcm_table).count()
metric("source_to_concept_map", "rows", n_stcm)
print(f"SOURCE_TO_CONCEPT_MAP: {n_stcm:,} rows (approved mapping release: {release_id or 'none'})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Persistent ids: person and visit key maps

# COMMAND ----------

def ensure_key_map(name, id_col, what):
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {META(name)} (
      source_system STRING NOT NULL, source_key STRING NOT NULL, {id_col} BIGINT NOT NULL,
      first_seen_run STRING, first_seen_at TIMESTAMP)
    CLUSTER BY (source_system, source_key)
    COMMENT 'Persistent {what} key map: source key to OMOP {id_col}. Ids are assigned once and never reused, so they stay stable across incremental loads and full rebuilds. source_key is a source identifier (PHI risk: identifier). Written by 20-omop54-load.'""")


def assign_ids(name, id_col, keys):
    km = META(name)
    keys.where("source_key IS NOT NULL").distinct().createOrReplaceTempView("__new_keys")
    r = spark.sql(f"""
    MERGE INTO {km} t
    USING (
      SELECT n.source_key, m.max_id + row_number() OVER (ORDER BY n.source_key) AS {id_col}
      FROM __new_keys n
      LEFT ANTI JOIN {km} k ON k.source_system = '{source_system}' AND k.source_key = n.source_key
      CROSS JOIN (SELECT coalesce(max({id_col}), 0) AS max_id FROM {km}) m
    ) s
    ON t.source_system = '{source_system}' AND t.source_key = s.source_key
    WHEN NOT MATCHED THEN INSERT (source_system, source_key, {id_col}, first_seen_run, first_seen_at)
      VALUES ('{source_system}', s.source_key, s.{id_col}, '{etl_run_id}', current_timestamp())""").first()
    metric(name, "new_keys", r["num_inserted_rows"])
    return spark.table(km).where(F.col("source_system") == source_system).select("source_key", id_col)


ensure_key_map("person_key_map", "person_id", "person")
ensure_key_map("visit_key_map", "visit_occurrence_id", "visit")
person_keys = assign_ids("person_key_map", "person_id", spark.table("stage_person").select(F.col("person_source_key").alias("source_key")))
visit_keys = assign_ids("visit_key_map", "visit_occurrence_id", spark.table("stage_visit").select(F.col("visit_source_key").alias("source_key")))
pk = person_keys.withColumnRenamed("source_key", "person_source_key")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. PERSON, OBSERVATION_PERIOD, VISIT_OCCURRENCE, DEATH

# COMMAND ----------

delete_missing = load_mode == "snapshot"
# Change data feed on the event tables: in incremental mode the persons whose events changed are read from it
for t in routing["tables"]:
    if spark.sql(f"SHOW TBLPROPERTIES {CDM(t)} ('delta.enableChangeDataFeed')").first()["value"] != "true":
        spark.sql(f"ALTER TABLE {CDM(t)} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
versions_before = {t: spark.sql(f"DESCRIBE HISTORY {CDM(t)} LIMIT 1").first()["version"] for t in ("condition_occurrence", "drug_exposure")}

sp = spark.table("stage_person")
metric("person", "staged", sp.count())
person = first_per_key(sp, ["person_source_key"]).join(pk, "person_source_key")
merge("person", conform(person, CDM("person")), ["person_id"], delete_missing)

op = (spark.table("stage_observation_period").join(pk, "person_source_key")
      .where("observation_period_start_date IS NOT NULL AND observation_period_end_date IS NOT NULL")
      .withColumn("observation_period_id", hash_id(F.lit("observation_period"), F.col("person_id"), F.col("observation_period_start_date"))))
merge("observation_period", conform(first_per_key(op, ["observation_period_id"]), CDM("observation_period")), ["observation_period_id"], delete_missing)

sv = spark.table("stage_visit")
metric("visit_occurrence", "staged", sv.count())
visits = (first_per_key(sv, ["visit_source_key"])
          .join(visit_keys.withColumnRenamed("source_key", "visit_source_key"), "visit_source_key")
          .join(pk, "person_source_key")
          .where("visit_start_date IS NOT NULL")
          .withColumn("visit_end_date", F.coalesce("visit_end_date", "visit_start_date")))
visits = visits.withColumn("preceding_visit_occurrence_id", F.lag("visit_occurrence_id").over(
    W.partitionBy("person_id").orderBy("visit_start_date", F.col("visit_start_datetime") if "visit_start_datetime" in visits.columns else F.lit(None), "visit_occurrence_id")))
merge("visit_occurrence", conform(visits, CDM("visit_occurrence")), ["visit_occurrence_id"], delete_missing)

if "stage_death" in views:
    death = first_per_key(spark.table("stage_death").join(pk, "person_source_key").where("death_date IS NOT NULL"), ["person_id"], [F.col("death_date")])
    merge("death", conform(death, CDM("death")), ["person_id"], delete_missing)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Events: concept resolution and domain routing into the STEM table

# COMMAND ----------

ev = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), [spark.table(v) for v in event_views])
ev = ev.select(*[(F.col(c) if c in ev.columns else F.lit(None)).cast(t).alias(c) for c, t in EVENT_COLUMNS.items()])
ev = ev.withColumn("event_source_key", F.coalesce("event_source_key", F.xxhash64(*[F.col(c) for c in EVENT_COLUMNS]).cast("string")))
# Sequence number for events that share a key, so every source event keeps its own stable id
w = W.partitionBy("source_table", "event_source_key").orderBy(F.xxhash64(*[F.col(c) for c in EVENT_COLUMNS]))
ev = ev.withColumn("event_key", F.concat_ws("|", "source_table", "event_source_key", F.row_number().over(w).cast("string")))

# Loaded persons and visits only (a visit whose person is unknown is not in the CDM)
cdm_persons = spark.table(CDM("person")).select("person_id")
cdm_visits = spark.table(CDM("visit_occurrence")).select("visit_occurrence_id")
ev = (ev.join(pk.join(cdm_persons, "person_id", "left_semi"), "person_source_key", "left")
        .join(visit_keys.withColumnRenamed("source_key", "visit_source_key").join(cdm_visits, "visit_occurrence_id", "left_semi"), "visit_source_key", "left"))

# Resolve each distinct code once
KEY = ["source_vocabulary_id", "source_code"]
codes = ev.select(*KEY).where("source_code IS NOT NULL").distinct()
concept = spark.table(CDM("concept"))
valid = "(invalid_reason IS NULL OR invalid_reason = '')"
src_concept = (codes.join(concept.select(F.col("vocabulary_id").alias("source_vocabulary_id"), F.col("concept_code").alias("source_code"), "concept_id"), KEY)
               .groupBy(*KEY).agg(F.min("concept_id").alias("source_concept_id")))
stcm = (spark.table(stcm_table).where(valid)
        .select(*KEY, "target_concept_id", F.col("source_concept_id").alias("stcm_source_concept_id")))
t_stcm = codes.join(stcm, KEY).select(*KEY, "target_concept_id", "stcm_source_concept_id", F.lit("source_to_concept_map").alias("mapping_method"))
cr = spark.table(CDM("concept_relationship")).where(valid)
maps_to = cr.where("relationship_id = 'Maps to'").select(F.col("concept_id_1").alias("source_concept_id"), F.col("concept_id_2").alias("target_concept_id"))
t_vocab = (src_concept.join(maps_to, "source_concept_id").join(t_stcm.select(*KEY).distinct(), KEY, "left_anti")
           .select(*KEY, "target_concept_id", F.lit(None).cast("bigint").alias("stcm_source_concept_id"), F.lit("maps_to").alias("mapping_method")))
std = concept.where(f"standard_concept = 'S' AND {valid}").select(F.col("concept_id").alias("target_concept_id"), F.col("domain_id").alias("target_domain_id"))
targets = (t_stcm.unionByName(t_vocab).join(std, "target_concept_id", "left")
           .where("target_concept_id = 0 OR target_domain_id IS NOT NULL"))          # 0 = reviewed: no standard concept
value_map = (src_concept.join(cr.where("relationship_id = 'Maps to value'").select(F.col("concept_id_1").alias("source_concept_id"), F.col("concept_id_2").alias("value_as_concept_id")), "source_concept_id")
             .groupBy(*KEY).agg(F.min("value_as_concept_id").alias("value_as_concept_id")))
code_map = (codes.join(src_concept, KEY, "left").join(targets, KEY, "left").join(value_map, KEY, "left")
            .withColumn("source_concept_id", F.coalesce("source_concept_id", "stcm_source_concept_id", F.lit(0)).cast("bigint")).drop("stcm_source_concept_id"))
ucum = (concept.where(f"vocabulary_id = 'UCUM' AND standard_concept = 'S' AND {valid}")
        .groupBy(F.col("concept_code").alias("unit_source_value")).agg(F.min("concept_id").alias("unit_concept_id")))

domain_case = F.coalesce(*[F.when(F.col("domain_id") == d, F.lit(t)) for d, t in routing["domain_tables"].items()], F.lit(routing["fallback_table"]))
stem = (ev.join(F.broadcast(code_map), KEY, "left").join(F.broadcast(ucum), "unit_source_value", "left")
        .withColumn("concept_id", F.coalesce("target_concept_id", F.lit(0)).cast("bigint"))
        .withColumn("source_concept_id", F.coalesce("source_concept_id", F.lit(0)).cast("bigint"))
        .withColumn("mapping_method", F.coalesce("mapping_method", F.lit("unmapped")))
        .withColumn("domain_id", F.when(F.col("concept_id") > 0, F.col("target_domain_id")).otherwise(F.col("default_domain")))
        .withColumn("target_table", domain_case)
        .withColumn("unit_concept_id", F.when(F.col("unit_source_value").isNotNull(), F.coalesce("unit_concept_id", F.lit(0))).cast("bigint"))
        .withColumn("status", F.when(F.col("person_id").isNull(), "dropped_no_person")
                               .when(F.col("start_date").isNull(), "dropped_no_start_date").otherwise("loaded")))
stem = stem.withColumn("ordinal", F.row_number().over(W.partitionBy("event_key", "target_table").orderBy("concept_id")))
stem = (stem.withColumn("event_id", hash_id(F.col("event_key"), F.col("target_table"), F.col("ordinal")))
        .drop("target_concept_id", "target_domain_id")
        .withColumn("etl_run_id", F.lit(etl_run_id)))
stem.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(STAGE("stem"))
spark.sql(f"COMMENT ON TABLE {STAGE('stem')} IS 'STEM staging table (OHDSI STEM pattern): every staged source event with its resolved standard concept, domain and target CDM table, persistent ids and load status. One row per event and target concept (one-to-many mappings produce several rows). Rewritten by every run of 20-omop54-load.'")
stem = spark.table(STAGE("stem"))

collisions = stem.where("status = 'loaded'").groupBy("target_table", "event_id").count().where("count > 1").count()
assert collisions == 0, f"{collisions} event id collisions; check the stage SQL event_source_key"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Merge the events into the CDM tables

# COMMAND ----------

loaded = stem.where("status = 'loaded'")
for t, spec in routing["tables"].items():
    rows = loaded.where(F.col("target_table") == t)
    cols = [F.col("event_id").alias(spec["id"]), F.col("person_id")] + [F.expr(e).alias(c) for c, e in spec["columns"].items()]
    merge(t, conform(rows.select(*cols), CDM(t)), [spec["id"]], delete_missing)

if "stage_cdm_source" in views:
    vv = spark.table(CDM("vocabulary")).where("vocabulary_id = 'None'").select("vocabulary_version").limit(1).collect()
    cs = (spark.table("stage_cdm_source")
          .withColumn("cdm_release_date", F.current_date()).withColumn("cdm_version", F.lit(CDM_VERSION))
          .withColumn("cdm_version_concept_id", F.lit(756265)).withColumn("vocabulary_version", F.lit(vv[0][0] if vv else None)))
    conform(cs, CDM("cdm_source")).write.insertInto(CDM("cdm_source"), overwrite=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Persons with changed events, mapping coverage, worklist and reconciliation

# COMMAND ----------

if cdm_mode == "rebuild":
    affected = spark.table(CDM("person")).select("person_id")
else:
    changes = [spark.sql(f"SELECT DISTINCT person_id FROM table_changes('{catalog}.{cdm_schema}.{t}', {v + 1})")
               for t, v in versions_before.items()
               if spark.sql(f"DESCRIBE HISTORY {CDM(t)} LIMIT 1").first()["version"] > v]
    affected = reduce(lambda a, b: a.unionByName(b), changes) if changes else spark.createDataFrame([], "person_id bigint")
affected.distinct().write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(STAGE("affected_persons"))
n_affected = spark.table(STAGE("affected_persons")).count()
metric("condition_era/drug_era", "affected_persons", n_affected)

cov = (loaded.groupBy("source_table", "source_vocabulary_id").agg(
            F.concat_ws(", ", F.array_sort(F.collect_set("target_table"))).alias("target_tables"),
            F.countDistinct("source_code").alias("distinct_codes"),
            F.countDistinct(F.when(F.col("concept_id") == 0, F.coalesce("source_code", F.lit("(no code)")))).alias("unmapped_codes"),
            F.countDistinct("event_key").alias("records"),
            F.countDistinct(F.when(F.col("concept_id") > 0, F.col("event_key"))).alias("records_with_standard_concept"))
       .withColumn("standard_concept_pct", F.round(100.0 * F.col("records_with_standard_concept") / F.col("records"), 2))
       .withColumn("profiled_at", F.lit(run_ts)))
cov_table = META("source_code_mapping_coverage")
cov.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(cov_table)
spark.sql(f"COMMENT ON TABLE {cov_table} IS 'Share of source events whose code has a standard OMOP concept, per source table and vocabulary, computed from the STEM table by 20-omop54-load. Unmapped events are loaded with concept 0, so this is also the CDM coverage.'")

wl = (loaded.where("concept_id = 0").groupBy("source_table", "source_vocabulary_id", "source_code").agg(
          F.max("source_description").alias("source_description"),
          F.max("source_value").alias("example_source_value"),
          F.max("default_domain").alias("expected_domain"),
          F.countDistinct("event_key").alias("n_records"),
          F.countDistinct("person_id").alias("n_persons_raw"),
          F.max(F.col("mapping_method") == "source_to_concept_map").alias("reviewed_no_map"))
      .select("source_table", "source_vocabulary_id", "source_code", "source_description", "example_source_value", "expected_domain", "n_records",
              F.when(F.col("n_persons_raw") >= 11, F.col("n_persons_raw")).alias("n_persons"),
              (F.col("n_persons_raw") < 11).alias("small_cell_suppressed"),
              F.when(F.col("reviewed_no_map"), "reviewed_no_map").otherwise("open").alias("review_status"),
              F.lit(run_ts).alias("detected_at")))
wl_table = META("unmapped_source_codes")
wl.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(wl_table)
spark.sql(f"COMMENT ON TABLE {wl_table} IS 'Mapping worklist: distinct source codes with no standard OMOP concept, with record and person counts (person counts below 11 suppressed) and the expected domain. Feed for 30-mapping-candidates and the mapping review app; approved mappings reach SOURCE_TO_CONCEPT_MAP through 31-mapping-release.'")

ev_stats = stem.groupBy("source_table").agg(
    F.countDistinct("event_key").alias("staged_events"),
    F.countDistinct(F.when(F.col("status") == "dropped_no_person", F.col("event_key"))).alias("dropped_no_person"),
    F.countDistinct(F.when(F.col("status") == "dropped_no_start_date", F.col("event_key"))).alias("dropped_no_start_date"),
    F.countDistinct(F.when((F.col("status") == "loaded") & (F.col("concept_id") == 0), F.col("event_key"))).alias("loaded_unmapped_events"),
    F.count(F.when(F.col("visit_source_key").isNotNull() & F.col("visit_occurrence_id").isNull(), 1)).alias("visit_not_found"),
    F.count(F.when(F.col("status") == "loaded", 1)).alias("cdm_rows")).collect()
for r in ev_stats:
    for k, v in r.asDict().items():
        if k != "source_table":
            metric(f"source:{r['source_table']}", k, v)
for r in loaded.groupBy("source_table", "target_table").count().collect():
    metric(f"source:{r['source_table']}", f"rows_to:{r['target_table']}", r["count"])

recon_table = META("load_reconciliation")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {recon_table} (
  run_id STRING, loaded_at TIMESTAMP, source_system STRING, cdm_mode STRING, load_mode STRING, mapping_release STRING,
  entity STRING, metric STRING, n BIGINT)
COMMENT 'Per run reconciliation of the generic loader: staged versus loaded rows per source table, rows dropped and why, rows per target CDM table, merge counts (inserted, updated, deleted) and new keys. Written by 20-omop54-load.'""")
spark.createDataFrame([(etl_run_id, run_ts, source_system, cdm_mode, load_mode, release_id, e, m, n) for e, m, n in recon],
                      spark.table(recon_table).schema).write.mode("append").saveAsTable(recon_table)

for name in ("person_key_map", "visit_key_map"):
    spark.sql(f"ALTER TABLE {META(name)} ALTER COLUMN source_key SET TAGS ('omop_phi_risk' = 'identifier')")

# COMMAND ----------

# DBTITLE 1,summary
display(spark.createDataFrame(merges, "table string, inserted long, updated long, deleted long"))
display(spark.table(cov_table).orderBy("source_table"))
display(spark.table(recon_table).where(F.col("run_id") == etl_run_id).where(F.col("loaded_at") >= F.lit(run_ts)).orderBy("entity", "metric"))
print(f"Persons with changed condition or drug events (for era derivation): {n_affected:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2026].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source). STEM pattern after OHDSI ETL-LambdaBuilder (Apache License 2.0).
