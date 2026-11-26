-- Databricks notebook source
-- MAGIC %md 
-- MAGIC You may find this series of notebooks at https://github.com/databricks-industry-solutions/omop-cdm. For more information about this solution accelerator, visit https://www.databricks.com/blog/2021/07/19/unlocking-the-power-of-health-data-with-a-modern-data-lakehouse.html.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # OMOP Vocabulary Setup
-- MAGIC Load the OMOP standardized vocabulary tables from CSV files in the landing volume (`<landing volume>/vocab/`). `01-download-data` copies the accelerator's sample extract (downloaded from [Athena](https://athena.ohdsi.org/search-terms/start), Dec 2021) there.
-- MAGIC To use a current vocabulary, download a bundle from [Athena](https://athena.ohdsi.org/search-terms/start) and upload the CSV files (gzipped or not, comma-separated with a header row) to the same folder.
-- MAGIC 
-- MAGIC <img align="right" width="700"  src="https://drive.google.com/uc?export=view&id=16TU2l7XHjQLugmS_McXegBXKMglD--Fr">

-- COMMAND ----------

-- MAGIC %run ./_config

-- COMMAND ----------

-- DBTITLE 1, config
-- MAGIC %python
-- MAGIC spark.sql(f"USE CATALOG {fq(catalog)}")
-- MAGIC spark.sql(f"USE SCHEMA {fq(cdm_schema)}")
-- MAGIC print(f"Loading vocabulary files from {vocab_landing_path} into {catalog}.{cdm_schema}")
-- MAGIC display(dbutils.fs.ls(vocab_landing_path))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Loading vocabularies as delta tables

-- COMMAND ----------

-- MAGIC %python
-- MAGIC 
-- MAGIC import gzip
-- MAGIC import os
-- MAGIC from pyspark.sql import functions as F
-- MAGIC from pyspark.sql import types as T
-- MAGIC
-- MAGIC # Vocabulary files are read as strings, then cast with try_* functions so one malformed row cannot fail
-- MAGIC # the load (serverless runs ANSI SQL). Rows that still cannot be parsed are written to
-- MAGIC # <dq_schema>.vocab_load_rejects and counted, instead of being silently turned into NULLs.
-- MAGIC #  - Comma-separated extracts (like the accelerator sample) can contain unescaped quotes in concept names
-- MAGIC #    (for example 0.5'"X396'"), so they are parsed with unescapedQuoteHandling=STOP_AT_CLOSING_QUOTE.
-- MAGIC #  - Athena bundles are tab-separated, unquoted and use yyyyMMdd dates; both formats are detected automatically.
-- MAGIC
-- MAGIC tablelist = ["CONCEPT","VOCABULARY","CONCEPT_ANCESTOR","CONCEPT_RELATIONSHIP","RELATIONSHIP","CONCEPT_SYNONYM","DOMAIN","CONCEPT_CLASS","DRUG_STRENGTH"]
-- MAGIC rejects_table = fq(catalog, dq_schema, "vocab_load_rejects")
-- MAGIC spark.sql(f"DROP TABLE IF EXISTS {rejects_table}")
-- MAGIC load_stats = []
-- MAGIC
-- MAGIC def typed(name, dtype):
-- MAGIC     c = f"`{name}`"
-- MAGIC     if isinstance(dtype, T.DateType):
-- MAGIC         return F.expr(f"coalesce(try_to_date({c}, 'yyyy-MM-dd'), try_to_date({c}, 'yyyyMMdd'))")
-- MAGIC     if isinstance(dtype, T.StringType):
-- MAGIC         return F.col(name)
-- MAGIC     return F.expr(f"try_cast({c} AS {dtype.simpleString()})")
-- MAGIC
-- MAGIC for table in tablelist:
-- MAGIC     src = next((f"{vocab_landing_path}/{table}{ext}" for ext in (".csv.gz", ".csv") if os.path.exists(f"{vocab_landing_path}/{table}{ext}")), None)
-- MAGIC     assert src, f"{table}.csv(.gz) not found in {vocab_landing_path}"
-- MAGIC     with (gzip.open if src.endswith(".gz") else open)(src, "rt", encoding="utf-8", errors="replace") as fh:
-- MAGIC         sep = "\t" if "\t" in fh.readline() else ","
-- MAGIC     reader = spark.read.option("header", True).option("sep", sep).option("inferSchema", False)
-- MAGIC     reader = reader.option("quote", "\u0000") if sep == "\t" else reader.option("unescapedQuoteHandling", "STOP_AT_CLOSING_QUOTE")
-- MAGIC     raw = reader.csv(src)
-- MAGIC
-- MAGIC     target = spark.table(table).schema
-- MAGIC     src_cols = {c.lower(): c for c in raw.columns}
-- MAGIC     as_str = raw.select([
-- MAGIC         (F.nullif(F.trim(F.col(f"`{src_cols[f.name.lower()]}`")), F.lit("")) if f.name.lower() in src_cols else F.lit(None).cast("string")).alias(f.name)
-- MAGIC         for f in target
-- MAGIC     ])
-- MAGIC     bad = F.lit(False)
-- MAGIC     for f in target:
-- MAGIC         if not isinstance(f.dataType, T.StringType):
-- MAGIC             bad = bad | (F.col(f.name).isNotNull() & typed(f.name, f.dataType).isNull())
-- MAGIC         if not f.nullable:
-- MAGIC             bad = bad | F.col(f.name).isNull()
-- MAGIC     stage = fq(catalog, dq_schema, f"_vocab_stage_{table.lower()}")
-- MAGIC     (as_str.withColumn("_bad", bad).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(stage))
-- MAGIC
-- MAGIC     staged = spark.table(stage)
-- MAGIC     good = staged.where(~F.col("_bad")).select([typed(f.name, f.dataType).cast(f.dataType).alias(f.name) for f in target])
-- MAGIC     good.write.insertInto(fq(catalog, cdm_schema, table.lower()), overwrite=True)
-- MAGIC     rejected = staged.where(F.col("_bad"))
-- MAGIC     n_rejected = rejected.count()
-- MAGIC     if n_rejected:
-- MAGIC         (rejected.select(F.lit(table).alias("table_name"), F.to_json(F.struct(*[c for c in staged.columns if c != "_bad"])).alias("raw_row"), F.current_timestamp().alias("rejected_at"))
-- MAGIC          .write.mode("append").saveAsTable(rejects_table))
-- MAGIC     n_loaded = spark.table(fq(catalog, cdm_schema, table.lower())).count()
-- MAGIC     spark.sql(f"DROP TABLE IF EXISTS {stage}")
-- MAGIC     load_stats.append((table, n_loaded, n_rejected))
-- MAGIC     print(f"{table:22s} loaded={n_loaded:>12,}  rejected={n_rejected:,}  ({'tab' if sep == chr(9) else 'comma'}-separated)")

-- COMMAND ----------

-- DBTITLE 1,display tables and counts of records
-- MAGIC %python
-- MAGIC display(spark.createDataFrame(load_stats, "table string, loaded_rows long, rejected_rows long"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Create vocab map tables

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### source_to_standard_vocab_map

-- COMMAND ----------

DROP TABLE IF EXISTS source_to_standard_vocab_map;

CREATE OR REPLACE TABLE source_to_standard_vocab_map AS WITH CTE_VOCAB_MAP AS (
  SELECT
    c.concept_code AS SOURCE_CODE,
    c.concept_id AS SOURCE_CONCEPT_ID,
    c.concept_name AS SOURCE_CODE_DESCRIPTION,
    c.vocabulary_id AS SOURCE_VOCABULARY_ID,
    c.domain_id AS SOURCE_DOMAIN_ID,
    c.CONCEPT_CLASS_ID AS SOURCE_CONCEPT_CLASS_ID,
    c.VALID_START_DATE AS SOURCE_VALID_START_DATE,
    c.VALID_END_DATE AS SOURCE_VALID_END_DATE,
    c.INVALID_REASON AS SOURCE_INVALID_REASON,
    c1.concept_id AS TARGET_CONCEPT_ID,
    c1.concept_name AS TARGET_CONCEPT_NAME,
    c1.VOCABULARY_ID AS TARGET_VOCABULARY_ID,
    c1.domain_id AS TARGET_DOMAIN_ID,
    c1.concept_class_id AS TARGET_CONCEPT_CLASS_ID,
    c1.INVALID_REASON AS TARGET_INVALID_REASON,
    c1.standard_concept AS TARGET_STANDARD_CONCEPT
  FROM
    CONCEPT C
    JOIN CONCEPT_RELATIONSHIP CR ON C.CONCEPT_ID = CR.CONCEPT_ID_1
    AND CR.invalid_reason IS NULL
    AND lower(cr.relationship_id) = 'maps to'
    JOIN CONCEPT C1 ON CR.CONCEPT_ID_2 = C1.CONCEPT_ID
    AND C1.INVALID_REASON IS NULL
  UNION
  SELECT
    source_code,
    SOURCE_CONCEPT_ID,
    SOURCE_CODE_DESCRIPTION,
    source_vocabulary_id,
    c1.domain_id AS SOURCE_DOMAIN_ID,
    c2.CONCEPT_CLASS_ID AS SOURCE_CONCEPT_CLASS_ID,
    c1.VALID_START_DATE AS SOURCE_VALID_START_DATE,
    c1.VALID_END_DATE AS SOURCE_VALID_END_DATE,
    stcm.INVALID_REASON AS SOURCE_INVALID_REASON,
    target_concept_id,
    c2.CONCEPT_NAME AS TARGET_CONCEPT_NAME,
    target_vocabulary_id,
    c2.domain_id AS TARGET_DOMAIN_ID,
    c2.concept_class_id AS TARGET_CONCEPT_CLASS_ID,
    c2.INVALID_REASON AS TARGET_INVALID_REASON,
    c2.standard_concept AS TARGET_STANDARD_CONCEPT
  FROM
    source_to_concept_map stcm
    LEFT OUTER JOIN CONCEPT c1 ON c1.concept_id = stcm.source_concept_id
    LEFT OUTER JOIN CONCEPT c2 ON c2.CONCEPT_ID = stcm.target_concept_id
  WHERE
    stcm.INVALID_REASON IS NULL
)
SELECT
  *
FROM
  CTE_VOCAB_MAP
  ;
SELECT * FROM source_to_standard_vocab_map LIMIT 100
;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### source_to_source_vocab_map

-- COMMAND ----------

DROP TABLE IF EXISTS source_to_source_vocab_map
;
CREATE OR REPLACE TABLE source_to_source_vocab_map AS WITH CTE_VOCAB_MAP AS (
  SELECT
    c.concept_code AS SOURCE_CODE,
    c.concept_id AS SOURCE_CONCEPT_ID,
    c.CONCEPT_NAME AS SOURCE_CODE_DESCRIPTION,
    c.vocabulary_id AS SOURCE_VOCABULARY_ID,
    c.domain_id AS SOURCE_DOMAIN_ID,
    c.concept_class_id AS SOURCE_CONCEPT_CLASS_ID,
    c.VALID_START_DATE AS SOURCE_VALID_START_DATE,
    c.VALID_END_DATE AS SOURCE_VALID_END_DATE,
    c.invalid_reason AS SOURCE_INVALID_REASON,
    c.concept_ID as TARGET_CONCEPT_ID,
    c.concept_name AS TARGET_CONCEPT_NAME,
    c.vocabulary_id AS TARGET_VOCABULARY_ID,
    c.domain_id AS TARGET_DOMAIN_ID,
    c.concept_class_id AS TARGET_CONCEPT_CLASS_ID,
    c.INVALID_REASON AS TARGET_INVALID_REASON,
    c.STANDARD_CONCEPT AS TARGET_STANDARD_CONCEPT
  FROM
    CONCEPT c
  UNION
  SELECT
    source_code,
    SOURCE_CONCEPT_ID,
    SOURCE_CODE_DESCRIPTION,
    source_vocabulary_id,
    c1.domain_id AS SOURCE_DOMAIN_ID,
    c2.CONCEPT_CLASS_ID AS SOURCE_CONCEPT_CLASS_ID,
    c1.VALID_START_DATE AS SOURCE_VALID_START_DATE,
    c1.VALID_END_DATE AS SOURCE_VALID_END_DATE,
    stcm.INVALID_REASON AS SOURCE_INVALID_REASON,
    target_concept_id,
    c2.CONCEPT_NAME AS TARGET_CONCEPT_NAME,
    target_vocabulary_id,
    c2.domain_id AS TARGET_DOMAIN_ID,
    c2.concept_class_id AS TARGET_CONCEPT_CLASS_ID,
    c2.INVALID_REASON AS TARGET_INVALID_REASON,
    c2.standard_concept AS TARGET_STANDARD_CONCEPT
  FROM
    source_to_concept_map stcm
    LEFT OUTER JOIN CONCEPT c1 ON c1.concept_id = stcm.source_concept_id
    LEFT OUTER JOIN CONCEPT c2 ON c2.CONCEPT_ID = stcm.target_concept_id
  WHERE
    stcm.INVALID_REASON IS NULL
)
SELECT
  *
FROM
  CTE_VOCAB_MAP
;
SELECT * FROM source_to_source_vocab_map LIMIT 100
;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2021].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).  All included or referenced third party libraries are subject to the licenses set forth below.
-- MAGIC 
-- MAGIC |Library Name|Library License|Library License URL|Library Source URL| 
-- MAGIC | :-: | :-:| :-: | :-:|
-- MAGIC |Synthea|Apache License 2.0|https://github.com/synthetichealth/synthea/blob/master/LICENSE| https://github.com/synthetichealth/synthea|
-- MAGIC | OHDSI/CommonDataModel| Apache License 2.0 | https://github.com/OHDSI/CommonDataModel/blob/master/LICENSE | https://github.com/OHDSI/CommonDataModel |
-- MAGIC | OHDSI/ETL-Synthea| Apache License 2.0 | https://github.com/OHDSI/ETL-Synthea/blob/master/LICENSE | https://github.com/OHDSI/ETL-Synthea |
-- MAGIC |OHDSI/OMOP-Queries|||https://github.com/OHDSI/OMOP-Queries|
-- MAGIC |The Book of OHDSI | Creative Commons Zero v1.0 Universal license.|https://ohdsi.github.io/TheBookOfOhdsi/index.html#license|https://ohdsi.github.io/TheBookOfOhdsi/|

-- COMMAND ----------


