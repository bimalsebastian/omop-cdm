# Databricks notebook source
# MAGIC %md
# MAGIC You may find this series of notebooks at https://github.com/databricks-industry-solutions/omop-cdm. For more information about this solution accelerator, visit https://www.databricks.com/blog/2021/07/19/unlocking-the-power-of-health-data-with-a-modern-data-lakehouse.html.

# COMMAND ----------

# MAGIC %md
# MAGIC # Ingest Synthea Records to Delta (bronze)
# MAGIC In this notebook we ingest synthetic patient records, generated using [synthea](https://github.com/synthetichealth/synthea/wiki), from the landing volume into Unity Catalog managed Delta tables in the bronze schema.
# MAGIC
# MAGIC `patient_sample_pct` keeps a deterministic sample of patients (by a hash of the patient id) **across all tables**, so the referential integrity between patients, encounters, conditions and so on is preserved. Use a small value (for example `10`) for quick test runs and `100` for the full ~90K population.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.text("patient_sample_pct", "100", "10 patient_sample_pct")
patient_sample_pct = int(dbutils.widgets.get("patient_sample_pct"))
assert 1 <= patient_sample_pct <= 100, "patient_sample_pct must be between 1 and 100"

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

# Identifier-like columns that must stay strings even when they look numeric
STRING_COLUMNS = {"ZIP", "SSN", "DRIVERS", "PASSPORT", "FIPS", "ID", "PATIENT", "ENCOUNTER", "PROVIDER", "PAYER", "ORGANIZATION", "PATIENTID"}

# Column that identifies the patient in each Synthea table (None = reference table, not sampled)
PATIENT_KEY = {
    "patients": "Id",
    "encounters": "PATIENT",
    "conditions": "PATIENT",
    "medications": "PATIENT",
    "procedures": "PATIENT",
    "observations": "PATIENT",
    "immunizations": "PATIENT",
    "allergies": "PATIENT",
    "careplans": "PATIENT",
    "devices": "PATIENT",
    "imaging_studies": "PATIENT",
    "supplies": "PATIENT",
    "payer_transitions": "PATIENT",
    "claims": "PATIENTID",
    "claims_transactions": "PATIENTID",
    "organizations": None,
    "providers": None,
    "payers": None,
}

datasets = sorted(f.name.strip("/") for f in dbutils.fs.ls(synthea_landing_path) if f.isDir())
print(f"Synthea tables found in {synthea_landing_path}: {datasets}")
assert "patients" in datasets, "No Synthea data found. Run 01-download-data first (or upload CSVs to the landing volume)."

# COMMAND ----------

# DBTITLE 1,read raw CSV and write UC managed bronze tables
counts = []
for dataset in datasets:
    path = f"{synthea_landing_path}/{dataset}"
    # Infer types, but keep code-like columns as strings: SNOMED/RxNorm/CVX/LOINC codes must join to the
    # vocabulary's string codes (ANSI SQL on serverless will not silently cast) and must keep leading zeros (CVX '08').
    inferred = spark.read.csv(path, header=True, inferSchema=True).schema
    schema = T.StructType([
        T.StructField(f.name, T.StringType() if (f.name.upper().endswith("CODE") or f.name.upper() in STRING_COLUMNS) else f.dataType, True)
        for f in inferred
    ])
    df = spark.read.csv(path, header=True, schema=schema)
    key = PATIENT_KEY.get(dataset)
    if patient_sample_pct < 100 and key and key in df.columns:
        df = df.where((F.abs(F.xxhash64(F.col(key))) % 100) < patient_sample_pct)
    target = fq(catalog, bronze_schema, dataset)
    (
        df.write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )
    spark.sql(f"COMMENT ON TABLE {target} IS 'Synthea synthetic EHR extract: {dataset} (bronze, {patient_sample_pct}% patient sample)'")
    counts.append((dataset, spark.table(target).count()))
    print(f"{dataset:20s} -> {target}: {counts[-1][1]:,} rows")

# COMMAND ----------

# DBTITLE 1,count of records
display(spark.createDataFrame(counts, "dataset string, n_records long").orderBy(F.desc("n_records")))

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2021].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).  All included or referenced third party libraries are subject to the licenses set forth below.
# MAGIC |Library Name|Library License|Library License URL|Library Source URL|
# MAGIC | :-: | :-:| :-: | :-:|
# MAGIC |Synthea|Apache License 2.0|https://github.com/synthetichealth/synthea/blob/master/LICENSE| https://github.com/synthetichealth/synthea|
