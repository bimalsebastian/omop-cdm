# Databricks notebook source
# MAGIC %md
# MAGIC # Ingest the Japanese claims extract: encoding, NFKC normalisation, ICD-10 and Japanese-era dates
# MAGIC Reads the CP932 (Shift-JIS) CSV files from `<landing volume>/japan_claims/` and writes bronze tables with English column names. The source dictionary (`meta/source_dictionaries/japan_claims.json`) is the single source of truth: it maps each Japanese header to a column name here, and `9-omop54-metadata-context` uses the same file to document the bronze tables.
# MAGIC
# MAGIC | Step | Why |
# MAGIC |---|---|
# MAGIC | Read with `encoding = windows-31j` | Japanese vendor files are usually Shift-JIS / CP932, not UTF-8. Reading them as UTF-8 corrupts every Japanese character |
# MAGIC | Unicode NFKC on identifiers, codes and names | Full-width ASCII (`Ｍ０００１`, `Ｅ１１９`) becomes half-width and half-width katakana (`ﾛｷｿﾌﾟﾛﾌｪﾝ`) becomes full-width, so the same code always matches |
# MAGIC | ICD-10 to OMOP format | `E119` becomes `E11.9`; `I50-` becomes `I50` (OHDSI JMDC convention: remove '-') |
# MAGIC | Dates | `YYYYMMDD`, `YYYYMM` and Japanese-era forms (`R050412` = 令和5年4月12日 = 2023-04-12; `H300101` = 平成30年1月1日) |

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import json
import re
import unicodedata
from datetime import date

from pyspark.sql import functions as F
from pyspark.sql import types as T

src = json.loads(read_repo_file("meta/source_dictionaries/japan_claims.json"))
in_dir = f"{landing_path}/japan_claims"
spark.sql(f"USE CATALOG {fq(catalog)}")


@F.udf(T.StringType())
def nfkc(s):
    return unicodedata.normalize("NFKC", s).strip() if s is not None else None


@F.udf(T.DateType())
def parse_jp_date(s):
    """YYYYMMDD, YYYYMM (first of month), or Japanese era R/H/S + YYMMDD."""
    if s is None:
        return None
    s = unicodedata.normalize("NFKC", s).strip()
    m = re.fullmatch(r"([RHS])(\d{2})(\d{2})(\d{2})", s)
    try:
        if m:
            base = {"R": 2018, "H": 1988, "S": 1925}[m.group(1)]
            return date(base + int(m.group(2)), int(m.group(3)), int(m.group(4)))
        if re.fullmatch(r"\d{8}", s):
            return date(int(s[:4]), int(s[4:6]), int(s[6:8]))
        if re.fullmatch(r"\d{6}", s):
            return date(int(s[:4]), int(s[4:6]), 1)
    except ValueError:
        return None
    return None


@F.udf(T.StringType())
def icd10_to_omop(s):
    """Japanese claim ICD-10 to the OMOP ICD10 concept_code format."""
    if s is None:
        return None
    c = re.sub(r"[-.\s]", "", unicodedata.normalize("NFKC", s).upper())
    if not c:
        return None
    return c if len(c) <= 3 else f"{c[:3]}.{c[3:]}"


def read_table(tname):
    tdef = src["tables"][tname]
    df = (spark.read.option("header", True).option("encoding", src["file_encoding"]).option("inferSchema", False)
          .csv(f"{in_dir}/{tdef['file']}"))
    missing = [h for h in tdef["columns"] if h not in df.columns]
    assert not missing, f"{tname}: expected Japanese headers not found: {missing}. Check the file encoding."
    return df.select([F.col(f"`{h}`").alias(c["name"]) for h, c in tdef["columns"].items()])

# COMMAND ----------

stats = []

members = read_table("members")
members = (members
    .withColumn("member_id_raw", F.col("member_id"))
    .withColumn("member_id", nfkc("member_id")))
stats.append(("members", "member ids normalised from full-width", members.where("member_id <> member_id_raw").count()))

receipts = read_table("receipts").withColumn("member_id", nfkc("member_id")).withColumn("days_of_care", F.col("days_of_care").cast("int"))

diagnoses = read_table("diagnoses")
diagnoses = (diagnoses
    .withColumn("member_id", nfkc("member_id"))
    .withColumn("disease_name_ja", nfkc("disease_name_ja"))
    .withColumn("icd10_code", icd10_to_omop("icd10_code_raw"))
    .withColumn("care_start_date", parse_jp_date("care_start_date_raw"))
    .withColumn("suspected_flag", F.col("suspected_flag").cast("int"))
    .withColumn("main_diagnosis_flag", F.col("main_diagnosis_flag").cast("int")))
stats += [
    ("diagnoses", "ICD-10 codes reformatted (dot added, dash or full-width removed)", diagnoses.where("icd10_code_raw IS NOT NULL AND icd10_code <> icd10_code_raw").count()),
    ("diagnoses", "full-width ICD-10 codes", diagnoses.where(F.col("icd10_code_raw").rlike("[Ａ-Ｚ０-９]")).count()),
    ("diagnoses", "Japanese-era dates parsed", diagnoses.where(F.col("care_start_date_raw").rlike("^[RHS][0-9]{6}$")).count()),
    ("diagnoses", "dates that could not be parsed", diagnoses.where("care_start_date_raw IS NOT NULL AND care_start_date IS NULL").count()),
    ("diagnoses", "suspected (疑い) diagnoses", diagnoses.where("suspected_flag = 1").count()),
    ("diagnoses", "diagnoses without an ICD-10 code", diagnoses.where("icd10_code IS NULL").count()),
]

drugs = read_table("drugs")
drugs = (drugs
    .withColumn("member_id", nfkc("member_id"))
    .withColumn("drug_name_ja_raw", F.col("drug_name_ja"))
    .withColumn("drug_name_ja", nfkc("drug_name_ja"))
    .withColumn("generic_name_ja", nfkc("generic_name_ja"))
    .withColumn("atc_code", F.nullif(nfkc("atc_code"), F.lit("")))
    .withColumn("dispense_date", parse_jp_date("dispense_date_raw"))
    .withColumn("days_supplied", F.col("days_supplied").cast("int"))
    .withColumn("quantity", F.col("quantity").cast("double")))
stats += [
    ("drugs", "names normalised (half-width katakana / full-width ASCII)", drugs.where("drug_name_ja <> drug_name_ja_raw").count()),
    ("drugs", "drug records without an ATC code", drugs.where("atc_code IS NULL").count()),
    ("drugs", "days supplied above 180 (capped in the ETL)", drugs.where("days_supplied > 180").count()),
]

for name, df in (("members", members), ("receipts", receipts), ("diagnoses", diagnoses), ("drugs", drugs)):
    target = fq(catalog, bronze_schema, name)
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    print(f"{name:10s} -> {target}: {spark.table(target).count():,} rows")

display(spark.createDataFrame(stats, "table string, check string, rows long"))

# COMMAND ----------

# DBTITLE 1,Japanese text survives end to end
display(spark.table(fq(catalog, bronze_schema, "diagnoses")).select("disease_name_ja", "icd10_code_raw", "icd10_code", "care_start_date_raw", "care_start_date").distinct().limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2026].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).
