# Databricks notebook source
# MAGIC %md
# MAGIC # Copy the OMOP vocabulary from another CDM schema
# MAGIC In a mapping factory each source gets its own CDM schema, but the vocabulary is loaded once. This notebook fills the vocabulary tables created by `2-omop54-cdm-setup` (keeping their types, comments and keys) from an already-loaded CDM schema, `vocab_source_schema`, instead of re-reading the Athena files. It also copies the helper lookups that the ETL uses.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.text("vocab_source_schema", "omop54", "10 vocab_source_schema")
vocab_source_schema = dbutils.widgets.get("vocab_source_schema").strip()
assert vocab_source_schema != cdm_schema, "vocab_source_schema must differ from cdm_schema"

VOCAB_TABLES = ["concept", "vocabulary", "domain", "concept_class", "concept_relationship", "relationship",
                "concept_synonym", "concept_ancestor", "drug_strength"]
HELPERS = ["source_to_standard_vocab_map", "source_to_source_vocab_map"]

counts = []
for t in VOCAB_TABLES:
    target = fq(catalog, cdm_schema, t)
    cols = ", ".join(f"`{c}`" for c in spark.table(target).columns)
    spark.sql(f"INSERT OVERWRITE {target} SELECT {cols} FROM {fq(catalog, vocab_source_schema, t)}")
    counts.append((t, spark.table(target).count()))
for t in HELPERS:
    spark.sql(f"CREATE OR REPLACE TABLE {fq(catalog, cdm_schema, t)} AS SELECT * FROM {fq(catalog, vocab_source_schema, t)}")
    counts.append((t, spark.table(fq(catalog, cdm_schema, t)).count()))
display(spark.createDataFrame(counts, "table string, rows long"))
