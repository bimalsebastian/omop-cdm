# Databricks notebook source
# MAGIC %md
# MAGIC # Config-driven ingest: landing files to bronze, driven by the source dictionary
# MAGIC One notebook ingests any delimited feed. The source dictionary (`meta/source_dictionaries/<source>.json`, named by the source profile) says how to read the files and what each column is; onboarding a new feed means writing that file, not a new ingest notebook.
# MAGIC
# MAGIC | Dictionary setting | Effect |
# MAGIC |---|---|
# MAGIC | `ingest.encoding`, `delimiter`, `header` | how the files are read (for example `windows-31j` for Japanese CP932 / Shift-JIS files) |
# MAGIC | `ingest.landing_subdir`, table `path` | where the files are, under the landing volume |
# MAGIC | `ingest.mode` | `snapshot`: each delivery is complete and replaces bronze. `append`: each delivery is a delta and is appended, tagged with `_ingest_run_id` |
# MAGIC | `ingest.max_reject_pct` | largest share of rows that may be rejected (required column NULL) before the run fails |
# MAGIC | `ingest.on_schema_drift` | `fail` or `warn` when a documented column is missing from a file or the file has columns the dictionary does not know. Missing `required` columns always fail |
# MAGIC | column `name` | bronze column name (for example Japanese header `加入者ID` to `member_id`) |
# MAGIC | column `type`, `formats` | `int`, `double`, `date`, `timestamp`... parsed with `try_*` functions; dates try each format in order (`yyyyMMdd`, `jp_era`) |
# MAGIC | column `normalise`, `transform` | functions from `_transforms` (`nfkc`, `trim`, `upper`, `icd10_omop`) |
# MAGIC | column `keep_raw` | keep the value as delivered in `<name>_raw` next to the cleaned value |
# MAGIC | column `required` | rows where it is NULL go to `<table>_rejected` with the reason; the run fails if more than `ingest.max_reject_pct` (default 0.1%) of rows are rejected |
# MAGIC | table `patient_key` | column used for the consistent `patient_sample_pct` sample across tables |
# MAGIC | table `primary_key` | duplicates are counted |
# MAGIC
# MAGIC Every run appends what it saw to `meta_schema.ingest_log`: rows read and written, columns added or missing (schema drift), values changed by normalisation, values that could not be parsed, rejected rows (NULLs in required columns) and duplicate keys.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# MAGIC %run ./_transforms

# COMMAND ----------

import json
import re
from datetime import datetime, timezone

dbutils.widgets.text("source_profile", "meta/source_profiles/synthea.json", "13 source_profile")
dbutils.widgets.text("patient_sample_pct", "100", "10 patient_sample_pct")
dbutils.widgets.text("etl_run_id", "", "11 etl_run_id")
source_profile_file = dbutils.widgets.get("source_profile").strip()
patient_sample_pct = int(dbutils.widgets.get("patient_sample_pct") or 100)
etl_run_id = dbutils.widgets.get("etl_run_id").strip() or "interactive"
assert 1 <= patient_sample_pct <= 100, "patient_sample_pct must be between 1 and 100"

profile = json.loads(read_repo_file(source_profile_file))
src = json.loads(read_repo_file(profile["source_dictionary"]))
ing = src["ingest"]
source_system = profile["source_system_tag"]
in_dir = f"{landing_path}/{ing['landing_subdir']}"
mode = ing.get("mode", "snapshot")
max_reject_pct = float(ing.get("max_reject_pct", 0.1))
drift_policy = ing.get("on_schema_drift", "warn")
assert mode in ("snapshot", "append") and drift_policy in ("fail", "warn")
run_ts = datetime.now(timezone.utc)

spark.sql(f"USE CATALOG {fq(catalog)}")
for s in (bronze_schema, meta_schema):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fq(catalog, s)}")
log_table = fq(catalog, meta_schema, "ingest_log")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {log_table} (
  run_id STRING, logged_at TIMESTAMP, source_system STRING, table_name STRING, event STRING,
  column_name STRING, n_rows BIGINT, detail STRING, severity STRING)
COMMENT 'What each ingest run saw, per source table: rows read and written, schema drift, normalised values, parse failures, required NULLs and duplicate keys. Written by 15-ingest-from-dictionary.'""")

events = []


def log(table, event, column=None, n=None, detail=None, severity="info"):
    events.append((etl_run_id, run_ts, source_system, table, event, column, None if n is None else int(n), detail, severity))


def sql_lit(s):
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


def safe_name(h):
    return re.sub(r"[^0-9A-Za-z_]+", "_", h).strip("_") or "col"


print(f"Ingest {source_system} from {in_dir} ({ing.get('encoding')}, mode={mode}, drift={drift_policy}, sample={patient_sample_pct}%)")

# COMMAND ----------

# DBTITLE 1,ingest each documented table
present = {f.name.rstrip("/") for f in dbutils.fs.ls(in_dir)}
documented_paths = {t["path"].rstrip("/") for t in src["tables"].values()}
for extra in sorted(present - documented_paths):
    log(extra, "undocumented_table", detail=f"in the landing folder, not in the dictionary ({ing.get('undocumented_tables', 'skip')})", severity="warn")

reader = (spark.read.format(ing.get("format", "csv")).option("header", ing.get("header", True))
          .option("encoding", ing.get("encoding", "UTF-8")).option("sep", ing.get("delimiter", ","))
          .option("inferSchema", False).option("mode", "PERMISSIVE"))
failures = []
written = []

for tname, tdef in src["tables"].items():
    path = f"{in_dir}/{tdef['path']}"
    if tdef["path"].rstrip("/") not in present:
        log(tname, "missing_table", detail=path, severity="error" if drift_policy == "fail" else "warn")
        if drift_policy == "fail":
            failures.append(f"{tname}: {path} not found")
        continue
    raw = reader.load(path)
    headers = raw.columns
    cols = tdef["columns"]

    missing = [h for h in cols if h not in headers]
    added = [h for h in headers if h not in cols]
    for h in missing:
        req = cols[h].get("required", False)
        log(tname, "missing_column", h, detail="required column missing" if req else "documented column not in the file; loaded as NULL",
            severity="error" if (req or drift_policy == "fail") else "warn")
        if req or drift_policy == "fail":
            failures.append(f"{tname}: column {h} missing")
    for h in added:
        log(tname, "new_column", h, detail=f"not in the dictionary; kept as string column {safe_name(h)}" if drift_policy == "warn" else "not in the dictionary",
            severity="error" if drift_policy == "fail" else "warn")
        if drift_policy == "fail":
            failures.append(f"{tname}: undocumented column {h}")
    if missing and len(missing) == len(cols):
        failures.append(f"{tname}: none of the documented headers found; check the encoding ({ing.get('encoding')}) and delimiter")
        continue

    # Pass 1: normalised strings, keeping the raw value for comparison
    specs = []
    sel = []
    for i, (h, cdef) in enumerate(cols.items()):
        rc = F.col(f"`{h}`") if h in headers else F.lit(None).cast("string")
        name = cdef.get("name", h)
        specs.append((i, h, name, cdef))
        sel += [rc.alias(f"__r{i}"), string_value(rc, cdef).alias(f"__s{i}")]
    extras = [(h, safe_name(h)) for h in added] if drift_policy == "warn" else []
    sel += [F.col(f"`{h}`").alias(f"__x_{n}") for h, n in extras]
    sel.append(F.col("_metadata.file_name").alias("__file"))
    stage = raw.select(*sel)

    # Pass 2: typed values and the sample flag
    key_idx = next((i for i, h, n, c in specs if n == tdef.get("patient_key")), None)
    keep = F.lit(True) if (patient_sample_pct >= 100 or key_idx is None) else (F.pmod(F.xxhash64(F.col(f"__s{key_idx}")), F.lit(100)) < patient_sample_pct)
    stage = stage.select("*", *[typed_value(f"__s{i}", c.get("type"), c.get("formats")).alias(f"__t{i}") for i, h, n, c in specs],
                         keep.alias("__keep"))
    req = [(i, n) for i, h, n, c in specs if c.get("required")]
    reason = F.concat_ws(", ", *[F.when(F.col(f"__t{i}").isNull(), F.lit(f"{n} is NULL")) for i, n in req]) if req else F.lit("")
    stage = stage.withColumn("__reason", F.when(reason != "", reason))

    # Profile what this delivery looks like
    aggs = [F.count(F.lit(1)).alias("rows_read"), F.count_if(F.col("__keep")).alias("rows_kept"),
            F.count_if(F.col("__keep") & F.col("__reason").isNotNull()).alias("rows_rejected")]
    for i, h, n, c in specs:
        if c.get("normalise") or c.get("transform"):
            aggs.append(F.count_if(F.col(f"__r{i}").isNotNull() & ~F.col(f"__r{i}").eqNullSafe(F.col(f"__s{i}"))).alias(f"norm{i}"))
        if (c.get("type") or "string") != "string":
            aggs.append(F.count_if(F.col(f"__s{i}").isNotNull() & F.col(f"__t{i}").isNull()).alias(f"parse{i}"))
        if c.get("required"):
            aggs.append(F.count_if(F.col("__keep") & F.col(f"__t{i}").isNull()).alias(f"req{i}"))
    prof = stage.agg(*aggs).first().asDict()
    log(tname, "rows_read", n=prof["rows_read"], detail=path)
    if prof["rows_read"] != prof["rows_kept"]:
        log(tname, "rows_sampled_out", n=prof["rows_read"] - prof["rows_kept"], detail=f"patient_sample_pct={patient_sample_pct} on {tdef.get('patient_key')}")
    for i, h, n, c in specs:
        if prof.get(f"norm{i}"):
            log(tname, "normalised_values", n, prof[f"norm{i}"], ", ".join(c.get("normalise", []) + ([c["transform"]] if c.get("transform") else [])))
        if prof.get(f"parse{i}"):
            log(tname, "parse_failures", n, prof[f"parse{i}"], f"not parseable as {c.get('type')} with formats {c.get('formats', [])}; loaded as NULL", "warn")
        if prof.get(f"req{i}"):
            log(tname, "required_nulls", n, prof[f"req{i}"], f"required column is NULL; rows moved to {tname}_rejected", "warn")
    rejected_pct = 100.0 * prof["rows_rejected"] / prof["rows_kept"] if prof["rows_kept"] else 0.0
    if prof["rows_rejected"]:
        log(tname, "rows_rejected", n=prof["rows_rejected"], detail=f"{rejected_pct:.4f}% of rows (limit {max_reject_pct}%)",
            severity="error" if rejected_pct > max_reject_pct else "warn")
        if rejected_pct > max_reject_pct:
            failures.append(f"{tname}: {prof['rows_rejected']:,} rows ({rejected_pct:.3f}%) rejected, above max_reject_pct={max_reject_pct}")

    # Write bronze
    out_cols = []
    for i, h, n, c in specs:
        out_cols.append(F.col(f"__t{i}").alias(n))
        if c.get("keep_raw"):
            out_cols.append(F.col(f"__r{i}").alias(f"{n}_raw"))
    out_cols += [F.col(f"__x_{x}").alias(x) for h, x in extras]
    out_cols += [F.col("__file").alias("_source_file"), F.lit(etl_run_id).alias("_ingest_run_id"), F.lit(run_ts).alias("_ingested_at")]
    def write(df, table):
        w = df.write.mode("overwrite" if mode == "snapshot" else "append")
        (w.option("overwriteSchema", "true") if mode == "snapshot" else w.option("mergeSchema", "true")).saveAsTable(table)

    target = fq(catalog, bronze_schema, tname)
    write(stage.where("__keep AND __reason IS NULL").select(*out_cols), target)
    n_written = prof["rows_kept"] - prof["rows_rejected"]
    rejects_table = fq(catalog, bronze_schema, f"{tname}_rejected")
    if prof["rows_rejected"] or spark.catalog.tableExists(f"{catalog}.{bronze_schema}.{tname}_rejected"):
        write(stage.where("__keep AND __reason IS NOT NULL").select(*out_cols, F.col("__reason").alias("_reject_reason")), rejects_table)
        spark.sql(f"COMMENT ON TABLE {rejects_table} IS {sql_lit(f'Rows of {tname} rejected at ingest (a required column is NULL), with the reason. Same sensitivity as the bronze table. Written by 15-ingest-from-dictionary.')}")
    log(tname, "rows_written", n=n_written, detail=f"{target} ({mode})")
    spark.sql(f"COMMENT ON TABLE {target} IS {sql_lit(tdef.get('description', tname) + f' (bronze, {mode}, {patient_sample_pct}% patient sample; written by 15-ingest-from-dictionary)')}")

    pk = [next(n for i, h, n, c in specs if h == k or n == k) for k in tdef.get("primary_key", [])]
    if pk:
        scope = spark.table(target) if mode == "snapshot" else spark.table(target).where(F.col("_ingest_run_id") == etl_run_id)
        dup = scope.groupBy(*pk).count().where("count > 1").agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0))).first()[0]
        if dup:
            log(tname, "duplicate_primary_key", ",".join(pk), dup, "rows sharing a primary key value with another row", "warn")
    written.append((tname, n_written))
    print(f"{tname:16s} -> {target}: {n_written:,} rows")

# COMMAND ----------

# DBTITLE 1,ingest log for this run
spark.createDataFrame(events, spark.table(log_table).schema).write.mode("append").saveAsTable(log_table)
display(spark.createDataFrame(events, spark.table(log_table).schema).orderBy("table_name", "event"))

# COMMAND ----------

if failures:
    raise RuntimeError(f"Ingest failed for {source_system}: " + "; ".join(failures[:20]))
print(f"Ingested {len(written)} tables, {sum(n for _, n in written):,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2026].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).
