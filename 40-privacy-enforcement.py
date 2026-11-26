# Databricks notebook source
# MAGIC %md
# MAGIC # Privacy enforcement: column masks driven by the PHI tags
# MAGIC The pipeline tags every column that carries personal data with `omop_phi_risk` (`9-omop54-metadata-context` from the OHDSI spec and the source dictionary; `20-omop54-load` on the key maps). This notebook turns those tags into Unity Catalog **column masks**, so the classification and the control cannot drift apart:
# MAGIC
# MAGIC | `omop_phi_risk` | Column type | Mask for users outside the PHI group |
# MAGIC |---|---|---|
# MAGIC | `identifier`, `direct_identifier` | string | SHA-256 hash (stable pseudonym: joins and counts still work) |
# MAGIC | `quasi_identifier` | date / timestamp | truncated to 1 January of the year |
# MAGIC | `quasi_identifier` | string | redacted |
# MAGIC | `free_text` | string | redacted |
# MAGIC | any of the above | numeric | NULL |
# MAGIC
# MAGIC Members of the account group `phi_group` and the principals in `etl_principals` (the identity the pipeline runs as, so it keeps reading real values) see the data unmasked. The schemas covered are the CDM, the metadata schema (key maps) and bronze. Masks are re-applied on every run, because a rebuild recreates the CDM tables.
# MAGIC
# MAGIC A SHA-256 pseudonym without a secret salt can be reversed by hashing candidate values when the identifier space is small; treat it as pseudonymisation, not anonymisation. Where tag-based ABAC policies are available in the workspace, the same tags can drive a schema-level policy instead of per-column masks.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.text("phi_group", "omop_phi_readers", "20 phi_group")
dbutils.widgets.text("etl_principals", "", "21 etl_principals")
dbutils.widgets.dropdown("privacy_action", "apply", ["apply", "remove"], "22 privacy_action")
dbutils.widgets.dropdown("verify_masks", "true", ["true", "false"], "23 verify_masks")
phi_group = dbutils.widgets.get("phi_group").strip()
me = spark.sql("SELECT current_user()").first()[0]
etl_principals = sorted({p.strip() for p in dbutils.widgets.get("etl_principals").split(",") if p.strip()} | {me})
action = dbutils.widgets.get("privacy_action")
verify = dbutils.widgets.get("verify_masks") == "true"
META = lambda t: fq(catalog, meta_schema, t)
TAG = "omop_phi_risk"


def lit(s):
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


print(f"PHI readers: group {phi_group} + {etl_principals}; action={action}")

# COMMAND ----------

# DBTITLE 1,mask functions (in the metadata schema)
allow = ", ".join(lit(p) for p in etl_principals)


def create_functions(allowlist_sql):
    stmts = [
        f"""CREATE OR REPLACE FUNCTION {META('omop_can_see_phi')}() RETURNS BOOLEAN
            COMMENT 'True for members of {phi_group} and the pipeline principals. Used by the OMOP column masks (40-privacy-enforcement).'
            RETURN is_account_group_member({lit(phi_group)}) OR current_user() IN ({allowlist_sql})""",
        f"""CREATE OR REPLACE FUNCTION {META('mask_hash_string')}(v STRING) RETURNS STRING
            COMMENT 'Column mask: SHA-256 pseudonym of an identifier unless the user may see PHI.'
            RETURN CASE WHEN {META('omop_can_see_phi')}() OR v IS NULL THEN v ELSE sha2(v, 256) END""",
        f"""CREATE OR REPLACE FUNCTION {META('mask_redact_string')}(v STRING) RETURNS STRING
            COMMENT 'Column mask: redacts free text and quasi-identifying strings unless the user may see PHI.'
            RETURN CASE WHEN {META('omop_can_see_phi')}() OR v IS NULL THEN v ELSE '[REDACTED]' END""",
        f"""CREATE OR REPLACE FUNCTION {META('mask_year_date')}(v DATE) RETURNS DATE
            COMMENT 'Column mask: truncates a date to 1 January of its year unless the user may see PHI.'
            RETURN CASE WHEN {META('omop_can_see_phi')}() THEN v ELSE trunc(v, 'YEAR') END""",
        f"""CREATE OR REPLACE FUNCTION {META('mask_year_timestamp')}(v TIMESTAMP) RETURNS TIMESTAMP
            COMMENT 'Column mask: truncates a timestamp to 1 January of its year unless the user may see PHI.'
            RETURN CASE WHEN {META('omop_can_see_phi')}() THEN v ELSE date_trunc('YEAR', v) END""",
    ]
    for t in ("INT", "BIGINT", "DOUBLE", "DECIMAL(38,6)"):
        name = "mask_null_" + t.split("(")[0].lower()
        stmts.append(f"""CREATE OR REPLACE FUNCTION {META(name)}(v {t}) RETURNS {t}
            COMMENT 'Column mask: NULL unless the user may see PHI.'
            RETURN CASE WHEN {META('omop_can_see_phi')}() THEN v ELSE NULL END""")
    for s in stmts:
        spark.sql(s)


create_functions(allow)


def mask_for(risk, data_type):
    dt = data_type.upper()
    if dt == "STRING":
        return "mask_hash_string" if risk in ("identifier", "direct_identifier") else "mask_redact_string"
    if dt == "DATE":
        return "mask_year_date"
    if dt.startswith("TIMESTAMP"):
        return "mask_year_timestamp"
    for t in ("BIGINT", "INT", "DOUBLE"):
        if dt == t or (t == "BIGINT" and dt == "LONG"):
            return f"mask_null_{t.lower()}"
    if dt.startswith("DECIMAL"):
        return None  # decimal masks must match precision and scale; none of the tagged columns is decimal
    return None

# COMMAND ----------

# DBTITLE 1,apply masks to every column tagged with a PHI risk
schemas = [s for s in (cdm_schema, meta_schema, bronze_schema)]
in_list = ", ".join(lit(s) for s in schemas)
tagged = spark.sql(f"""
  SELECT t.schema_name, t.table_name, t.column_name, t.tag_value AS risk, c.data_type
  FROM {fq(catalog, 'information_schema', 'column_tags')} t
  JOIN {fq(catalog, 'information_schema', 'columns')} c
    ON c.table_schema = t.schema_name AND c.table_name = t.table_name AND c.column_name = t.column_name
  JOIN {fq(catalog, 'information_schema', 'tables')} tb
    ON tb.table_schema = t.schema_name AND tb.table_name = t.table_name AND tb.table_type IN ('MANAGED', 'EXTERNAL')
  WHERE t.tag_name = {lit(TAG)} AND t.schema_name IN ({in_list})
    AND t.tag_value IN ('identifier', 'direct_identifier', 'quasi_identifier', 'free_text')
  ORDER BY 1, 2, 3""").collect()

applied, skipped, failed = [], [], []
for r in tagged:
    fn = mask_for(r["risk"], r["data_type"])
    target = f"{fq(catalog, r['schema_name'], r['table_name'])}"
    try:
        if action == "remove":
            spark.sql(f"ALTER TABLE {target} ALTER COLUMN `{r['column_name']}` DROP MASK")
            applied.append((r["schema_name"], r["table_name"], r["column_name"], r["risk"], r["data_type"], "removed"))
        elif fn is None:
            skipped.append((r["schema_name"], r["table_name"], r["column_name"], r["risk"], r["data_type"], "no mask for this type"))
        else:
            spark.sql(f"ALTER TABLE {target} ALTER COLUMN `{r['column_name']}` SET MASK {META(fn)}")
            applied.append((r["schema_name"], r["table_name"], r["column_name"], r["risk"], r["data_type"], fn))
    except Exception as e:
        failed.append((r["schema_name"], r["table_name"], r["column_name"], r["risk"], r["data_type"], str(e)[:200]))

schema = "schema string, table string, column string, phi_risk string, data_type string, mask string"
display(spark.createDataFrame(applied + skipped + failed, schema))
print(f"{len(applied)} masks {'removed' if action == 'remove' else 'applied'}, {len(skipped)} skipped, {len(failed)} failed")

# COMMAND ----------

# DBTITLE 1,verify: what a user outside the PHI group sees
if verify and action == "apply" and applied:
    s, t, c = next(((a[0], a[1], a[2]) for a in applied if a[5] == "mask_hash_string"), applied[0][:3])
    q = f"SELECT `{c}` AS value FROM {fq(catalog, s, t)} WHERE `{c}` IS NOT NULL LIMIT 3"
    as_pipeline = [r["value"] for r in spark.sql(q).collect()]
    create_functions("'__nobody__'")           # temporarily drop the allowlist (the group still applies)
    try:
        as_reader = [r["value"] for r in spark.sql(q).collect()]
    finally:
        create_functions(allow)
    print(f"{s}.{t}.{c}\n  pipeline principal sees: {as_pipeline}\n  other users see:         {as_reader}")
    assert as_pipeline != as_reader or not as_pipeline, "masking had no effect"

if failed:
    raise RuntimeError(f"{len(failed)} masks could not be applied: {failed[:3]}")

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2026].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).
