# Databricks notebook source
# MAGIC %md
# MAGIC You may find this series of notebooks at https://github.com/databricks-industry-solutions/omop-cdm. For more information about this solution accelerator, visit https://www.databricks.com/blog/2021/07/19/unlocking-the-power-of-health-data-with-a-modern-data-lakehouse.html.

# COMMAND ----------

# MAGIC %md
# MAGIC # Data quality gate for the OMOP CDM v5.4 (DQX)
# MAGIC Runs [Databricks Labs DQX](https://github.com/databrickslabs/dqx) checks over every populated CDM table. The checks are generated from the OHDSI specification by `tools/generate_dq_checks.py` (`dq/omop54_dqx_checks.json`) and follow the categories of the [OHDSI Data Quality Dashboard](https://ohdsi.github.io/DataQualityDashboard/):
# MAGIC
# MAGIC | DQD check | What it tests | Criticality |
# MAGIC |---|---|---|
# MAGIC | isRequired | required fields are populated | error |
# MAGIC | isPrimaryKey | primary keys are unique | error |
# MAGIC | isForeignKey | person, visit, provider, care site and similar references resolve | error |
# MAGIC | fkConcept | `*_concept_id` values exist in `CONCEPT` | warn |
# MAGIC | plausibleTemporalAfter | end dates are on or after start dates | warn |
# MAGIC | plausibleValueLow/High | birth year is plausible | warn |
# MAGIC | standardConceptRecordCompleteness | each domain's main concept is mapped (not 0) | warn (5% threshold) |
# MAGIC
# MAGIC After the row-level DQX checks, dataset-level checks run as SQL aggregates (`dataset_checks` in the same file): `isStandardValidConcept` (error), `plausibleAfterBirth`, `plausibleBeforeDeath` and `withinObservationPeriod` (warnings), as in the OHDSI Data Quality Dashboard.
# MAGIC
# MAGIC Results are written to the `dq_schema`:
# MAGIC - `dq_check_results`: one row per check per run (history), with failing row counts, % failing, threshold and PASS/FAIL.
# MAGIC - `dq_latest`: view over the latest run.
# MAGIC - `<table>_quarantine`: rows that failed at least one **error**-level check in the latest run, with DQX `_errors` / `_warnings` detail.
# MAGIC
# MAGIC Set `fail_on_error` to `true` to make the job fail when any error-level check fails, so the CDM is not released.

# COMMAND ----------

# MAGIC %pip install databricks-labs-dqx==0.17.2 --quiet
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.dropdown("fail_on_error", "false", ["true", "false"], "10 fail_on_error")
dbutils.widgets.text("dq_checks_file", "dq/omop54_dqx_checks.json", "11 dq_checks_file")
fail_on_error = dbutils.widgets.get("fail_on_error") == "true"
checks_file = dbutils.widgets.get("dq_checks_file")

# COMMAND ----------

import json
import os
import uuid
from datetime import datetime, timezone

from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient
from pyspark.sql import functions as F

spark.sql(f"USE CATALOG {fq(catalog)}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fq(catalog, dq_schema)}")

spec = json.loads(read_repo_file(checks_file))

ref_prefix = f"{catalog}.{cdm_schema}"
checks_by_table: dict[str, list[dict]] = {}
for c in spec["checks"]:
    dqx_rule = json.loads(json.dumps(c["dqx"]).replace("{catalog}.{cdm_schema}", ref_prefix))
    checks_by_table.setdefault(c["table"], []).append({**c, "dqx": dqx_rule})

dq_engine = DQEngine(WorkspaceClient())
status = dq_engine.validate_checks([c["dqx"] for cs in checks_by_table.values() for c in cs])
assert not status.has_errors, status.errors
print(f"{sum(len(v) for v in checks_by_table.values())} checks across {len(checks_by_table)} tables (CDM v{spec['cdm_version']})")

# COMMAND ----------

# DBTITLE 1,run the checks table by table
run_id = str(uuid.uuid4())
run_ts = datetime.now(timezone.utc)
result_rows = []

for table, table_checks in sorted(checks_by_table.items()):
    df = spark.table(fq(catalog, cdm_schema, table))
    total = df.count()
    if total == 0:
        continue  # nothing to check; table not populated by this ETL
    # Serverless compute does not support caching, so the checked DataFrame is evaluated twice (summary + quarantine).
    checked = dq_engine.apply_checks_by_metadata(df, [c["dqx"] for c in table_checks])

    failures = (
        checked.select(F.explode("_errors").alias("r"))
        .unionByName(checked.select(F.explode("_warnings").alias("r")))
        .groupBy(F.col("r.name").alias("name"))
        .count()
        .collect()
    )
    failed = {r["name"]: r["count"] for r in failures}

    for c in table_checks:
        name = c["dqx"]["name"]
        n_failed = int(failed.get(name, 0))
        pct = 100.0 * n_failed / total
        result_rows.append(
            (run_id, run_ts, table, name, c["dqd_check"], c["dqx"]["criticality"], c["dqx"]["check"]["function"],
             total, n_failed, round(pct, 4), float(c["threshold_pct"]), "FAIL" if pct > c["threshold_pct"] else "PASS")
        )

    quarantine = checked.where(F.col("_errors").isNotNull() & (F.size("_errors") > 0))
    q_table = fq(catalog, dq_schema, f"{table}_quarantine")
    quarantine.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(q_table)
    n_fail_checks = sum(1 for r in result_rows if r[2] == table and r[-1] == "FAIL")
    print(f"{table:24s} rows={total:>12,}  checks={len(table_checks):3d}  failing checks={n_fail_checks}")

# COMMAND ----------

# DBTITLE 1,dataset-level checks (OHDSI DQD: standard and valid concepts, plausible dates, observation periods)
from concurrent.futures import ThreadPoolExecutor

populated = {t for t in {c["table"] for c in spec.get("dataset_checks", [])} if spark.table(fq(catalog, cdm_schema, t)).limit(1).count()}
dataset_checks = [c for c in spec.get("dataset_checks", []) if c["table"] in populated]


def run_dataset_check(c):
    r = spark.sql(c["sql"].replace("{catalog}.{cdm_schema}", f"{fq(catalog)}.{fq(cdm_schema)}")).first()
    n, d = int(r["num_violated"] or 0), int(r["num_denominator"] or 0)
    pct = 100.0 * n / d if d else 0.0
    return (run_id, run_ts, c["table"], c["name"], c["dqd_check"], c["criticality"], "sql_aggregate",
            d, n, round(pct, 4), float(c["threshold_pct"]), "FAIL" if pct > c["threshold_pct"] else "PASS")


with ThreadPoolExecutor(max_workers=8) as pool:
    dataset_rows = list(pool.map(run_dataset_check, dataset_checks))
result_rows += dataset_rows
print(f"{len(dataset_rows)} dataset-level checks on {len(populated)} populated tables; failing: "
      f"{sum(1 for r in dataset_rows if r[-1] == 'FAIL')}")

# COMMAND ----------

# DBTITLE 1,write results
results = spark.createDataFrame(
    result_rows,
    "run_id string, run_ts timestamp, table_name string, check_name string, dqd_check string, criticality string, "
    "dqx_function string, total_rows long, failed_rows long, failed_pct double, threshold_pct double, status string",
)
results_table = fq(catalog, dq_schema, "dq_check_results")
results.write.mode("append").option("mergeSchema", "true").saveAsTable(results_table)
spark.sql(f"COMMENT ON TABLE {results_table} IS 'OMOP CDM data quality results (DQX checks, OHDSI DQD categories). One row per check per run.'")
spark.sql(
    f"CREATE OR REPLACE VIEW {fq(catalog, dq_schema, 'dq_latest')} "
    f"COMMENT 'Latest data quality run for the OMOP CDM' AS "
    f"SELECT * FROM {results_table} WHERE run_ts = (SELECT max(run_ts) FROM {results_table})"
)

summary = (
    results.groupBy("dqd_check", "criticality")
    .agg(F.count("*").alias("checks"), F.sum(F.when(F.col("status") == "FAIL", 1).otherwise(0)).alias("failing"))
    .orderBy("criticality", "dqd_check")
)
display(summary)
display(results.where("status = 'FAIL'").orderBy(F.desc("failed_pct")))

# COMMAND ----------

# DBTITLE 1,gate
error_failures = results.where("criticality = 'error' AND status = 'FAIL'").count()
print(f"Run {run_id}: {error_failures} error-level check(s) failing.")
if fail_on_error and error_failures:
    raise Exception(f"Data quality gate failed: {error_failures} error-level check(s). See {catalog}.{dq_schema}.dq_latest")

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2021].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source). DQX: Databricks License (https://github.com/databrickslabs/dqx). Check categories adapted from the OHDSI Data Quality Dashboard (Apache License 2.0).
