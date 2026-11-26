# Databricks notebook source
# MAGIC %md
# MAGIC You may find this series of notebooks at https://github.com/databricks-industry-solutions/omop-cdm. For more information about this solution accelerator, visit https://www.databricks.com/blog/2021/07/19/unlocking-the-power-of-health-data-with-a-modern-data-lakehouse.html.

# COMMAND ----------

# MAGIC %md
# MAGIC # Setup: Unity Catalog schemas and landing volume
# MAGIC Creates (if missing) the schemas and the landing volume used by the rest of the pipeline. The catalog must already exist and you need `USE CATALOG` and `CREATE SCHEMA` on it.
# MAGIC
# MAGIC The CDM schema itself is (re)created by `2-omop54-cdm-setup`.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

spark.sql(f"USE CATALOG {fq(catalog)}")
for schema, comment in [
    (bronze_schema, "Raw Synthea synthetic EHR tables (bronze) and the landing volume for downloaded files"),
    (dq_schema, "Data quality results for the OMOP CDM v5.4 tables (DQX checks and OHDSI DQD-style metrics)"),
    (meta_schema, "Metadata and context for the OMOP CDM: data dictionary, profiles, mapping coverage, mapping worklist and metric views"),
    (stage_schema, "STEM staging for the OMOP CDM: source events with resolved concepts and target tables (working data)"),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fq(catalog, schema)} COMMENT '{comment}'")

spark.sql(
    f"CREATE VOLUME IF NOT EXISTS {fq(catalog, bronze_schema, landing_volume)} "
    "COMMENT 'Landing zone for Synthea CSV extracts and OMOP vocabulary (Athena) files'"
)

for p in (synthea_landing_path, vocab_landing_path):
    dbutils.fs.mkdirs(p)

display(spark.sql(f"SHOW SCHEMAS IN {fq(catalog)}"))

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2021].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).
