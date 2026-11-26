# Databricks notebook source
# MAGIC %md
# MAGIC # Mapping review loop, step 3: publish approved mappings as a versioned release
# MAGIC Collects the decisions approved in the mapping review app (`meta_schema.mapping_decisions`, status `approved`), checks them, and publishes them as the next release:
# MAGIC
# MAGIC | Check | Why |
# MAGIC |---|---|
# MAGIC | the approver is not the proposer | separation of duties (the app enforces it too; this is the control that counts) |
# MAGIC | the target concept exists, is standard and is valid in the **current** vocabulary (or is 0 for "no standard concept") | a vocabulary refresh can deprecate a concept after it was approved |
# MAGIC | one decision per source code (the latest approval wins) | |
# MAGIC
# MAGIC | Output | Content |
# MAGIC |---|---|
# MAGIC | `meta_schema.approved_mappings` | every mapping in force, in `SOURCE_TO_CONCEPT_MAP` columns plus `release_id`, proposer and approver. `20-omop54-load` reads it and gives it precedence over source-derived mappings |
# MAGIC | `meta_schema.mapping_releases` | one row per release: counts of new and changed mappings, who released it, and the Delta version of `approved_mappings`, so any earlier release can be read back with time travel |
# MAGIC
# MAGIC Run the source's pipeline with `cdm_mode = incremental` afterwards: the changed events are re-routed and merged, and the coverage goes up.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

from datetime import datetime, timezone

from pyspark.sql import Window as W
from pyspark.sql import functions as F

dbutils.widgets.text("release_note", "", "20 release_note")
release_note = dbutils.widgets.get("release_note").strip()
META = lambda t: fq(catalog, meta_schema, t)
CDM = lambda t: fq(catalog, cdm_schema, t)
run_ts = datetime.now(timezone.utc)
me = spark.sql("SELECT current_user()").first()[0]

spark.sql(f"""CREATE TABLE IF NOT EXISTS {META('mapping_releases')} (
  release_id STRING NOT NULL, released_at TIMESTAMP, released_by STRING, n_mappings BIGINT, n_new BIGINT, n_changed BIGINT,
  n_rejected_checks BIGINT, approved_mappings_version BIGINT, note STRING)
COMMENT 'Versioned releases of SME-approved source-to-concept mappings. approved_mappings_version is the Delta version of approved_mappings for that release (read it back with VERSION AS OF). Written by 31-mapping-release.'""")
assert spark.catalog.tableExists(f"{catalog}.{meta_schema}.mapping_decisions"), "no mapping_decisions yet: run 30-mapping-candidates and review in the app first"

decisions = spark.table(META("mapping_decisions"))
pending = decisions.where("status = 'approved' AND released_in IS NULL")
n_pending = pending.count()
print(f"approved decisions not yet released: {n_pending}")
if n_pending == 0:
    dbutils.notebook.exit("nothing to release")

# COMMAND ----------

# DBTITLE 1,check the approved decisions
concept = spark.table(CDM("concept")).select(F.col("concept_id").alias("target_concept_id"), "standard_concept", "invalid_reason",
                                              F.col("vocabulary_id").alias("concept_vocabulary_id"), F.col("concept_name").alias("concept_name_now"))
checked = (pending.join(concept, "target_concept_id", "left")
           .withColumn("check", F.when(F.col("reviewed_by").isNull() | (F.col("reviewed_by") == F.col("proposed_by")), "approver must differ from proposer")
                                 .when((F.col("decision") == "map") & F.col("standard_concept").isNull(), "target concept not found in the vocabulary")
                                 .when((F.col("decision") == "map") & ((F.col("standard_concept") != "S") | (F.coalesce(F.col("invalid_reason"), F.lit("")) != "")),
                                       "target concept is not standard and valid in the current vocabulary")
                                 .when(~F.col("decision").isin("map", "no_map"), "unknown decision")))
rejected = checked.where("check IS NOT NULL")
display(rejected.select("decision_id", "source_vocabulary_id", "source_code", "target_concept_id", "proposed_by", "reviewed_by", "check"))
ok = checked.where("check IS NULL")
latest = ok.withColumn("rn", F.row_number().over(W.partitionBy("source_vocabulary_id", "source_code").orderBy(F.desc("reviewed_at"), F.desc("decision_id")))).where("rn = 1").drop("rn")

# COMMAND ----------

# DBTITLE 1,build and publish the release
prev_id = spark.table(META("mapping_releases")).agg(F.max("release_id")).first()[0]
release_id = f"r{(int(prev_id[1:]) + 1 if prev_id else 1):04d}"
new_rows = latest.select(
    "source_code", F.lit(0).cast("bigint").alias("source_concept_id"), "source_vocabulary_id",
    F.coalesce("source_description", F.lit("")).alias("source_code_description"),
    F.when(F.col("decision") == "map", F.col("target_concept_id")).otherwise(F.lit(0)).cast("bigint").alias("target_concept_id"),
    F.when(F.col("decision") == "map", F.col("concept_vocabulary_id")).otherwise(F.lit("None")).alias("target_vocabulary_id"),
    F.lit(run_ts.date()).alias("valid_start_date"), F.lit("2099-12-31").cast("date").alias("valid_end_date"),
    F.lit(None).cast("string").alias("invalid_reason"),
    F.lit(release_id).alias("release_id"), "decision_id", "proposed_by", F.col("reviewed_by").alias("approved_by"),
    F.lit(run_ts).alias("released_at"))

am = META("approved_mappings")
if spark.catalog.tableExists(f"{catalog}.{meta_schema}.approved_mappings"):
    current = spark.table(am)
    keys = new_rows.select("source_vocabulary_id", "source_code", F.col("target_concept_id").alias("new_target"))
    diff = keys.join(current.select("source_vocabulary_id", "source_code", "target_concept_id"), ["source_vocabulary_id", "source_code"], "left")
    n_new = diff.where("target_concept_id IS NULL").count()
    n_changed = diff.where("target_concept_id IS NOT NULL AND target_concept_id <> new_target").count()
    carried = current.join(new_rows.select("source_vocabulary_id", "source_code"), ["source_vocabulary_id", "source_code"], "left_anti")
    release = carried.unionByName(new_rows).withColumn("release_id", F.lit(release_id))   # Delta: overwriting a table it reads is safe
else:
    n_new, n_changed = new_rows.count(), 0
    release = new_rows
release.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(am)
spark.sql(f"COMMENT ON TABLE {am} IS 'SME-approved source-to-concept mappings in force (current release), in SOURCE_TO_CONCEPT_MAP columns plus release, proposer and approver. target_concept_id 0 means reviewed: no suitable standard concept. Read by 20-omop54-load, which gives these precedence. Written by 31-mapping-release.'")
version = spark.sql(f"DESCRIBE HISTORY {am} LIMIT 1").first()["version"]
n_mappings = spark.table(am).count()

spark.createDataFrame([(release_id, run_ts, me, n_mappings, n_new, n_changed, rejected.count(), version, release_note or None)],
                      spark.table(META("mapping_releases")).schema).write.mode("append").saveAsTable(META("mapping_releases"))

# released decisions; older approvals for the same code are superseded; decisions that failed a check go back to review
outcome = (checked.join(latest.select("decision_id", F.lit(True).alias("is_latest")), "decision_id", "left")
           .select("decision_id", "check",
                   F.when(F.col("check").isNotNull(), "returned").when(F.col("is_latest"), "approved").otherwise("superseded").alias("new_status")))
outcome.createOrReplaceTempView("__outcome")
spark.sql(f"""MERGE INTO {META('mapping_decisions')} t USING __outcome s ON t.decision_id = s.decision_id
              WHEN MATCHED THEN UPDATE SET
                status = s.new_status,
                released_in = CASE WHEN s.new_status = 'returned' THEN NULL ELSE '{release_id}' END,
                review_comment = CASE WHEN s.check IS NULL THEN t.review_comment
                                      ELSE concat_ws(' | ', t.review_comment, concat('release check: ', s.check)) END""")

print(f"Release {release_id}: {n_mappings} mappings in force ({n_new} new, {n_changed} changed); "
      f"{rejected.count()} approved decisions failed the checks; approved_mappings version {version}")
display(spark.table(META("mapping_releases")).orderBy(F.desc("release_id")))

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2026].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).
