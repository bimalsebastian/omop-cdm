# Databricks notebook source
# MAGIC %md
# MAGIC # Grant the mapping review app access to the mapping tables
# MAGIC The mapping review app (`apps/mapping_review`) reads the worklist, the candidates and the vocabulary, and writes decisions, as its own **service principal**. Reviewers are identified by their signed-in user in every decision row, but Unity Catalog sees the app. This notebook grants that principal the minimum it needs, for every source CDM listed in `app_sources` (`meta_schema|cdm_schema` pairs separated by `;`):
# MAGIC
# MAGIC | Object | Privilege |
# MAGIC |---|---|
# MAGIC | catalog | `USE CATALOG` |
# MAGIC | meta and CDM schemas | `USE SCHEMA` |
# MAGIC | `unmapped_source_codes`, `mapping_candidates`, `mapping_releases`, CDM `concept` | `SELECT` |
# MAGIC | `mapping_decisions` | `SELECT`, `MODIFY` |
# MAGIC
# MAGIC The app cannot read clinical tables, and it cannot write approved mappings: only `31-mapping-release` publishes them.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

from databricks.sdk import WorkspaceClient

dbutils.widgets.text("app_name", "omop-mapping-review", "20 app_name")
dbutils.widgets.text("app_sources", "omop54_meta|omop54;omop54_jp_meta|omop54_jp", "21 app_sources")
app_name = dbutils.widgets.get("app_name").strip()
pairs = [tuple(p.split("|")) for p in dbutils.widgets.get("app_sources").split(";") if p.count("|") == 1]

app = WorkspaceClient().apps.get(app_name)
sp = app.service_principal_client_id
assert sp, f"app {app_name} has no service principal yet"
grantee = f"`{sp}`"
print(f"app {app_name}: service principal {app.service_principal_name} ({sp})")

statements = [f"GRANT USE CATALOG ON CATALOG {fq(catalog)} TO {grantee}"]
for meta, cdm in pairs:
    for s in (meta, cdm):
        statements.append(f"GRANT USE SCHEMA ON SCHEMA {fq(catalog, s)} TO {grantee}")
    statements.append(f"GRANT SELECT ON TABLE {fq(catalog, cdm, 'concept')} TO {grantee}")
    for t, privs in (("unmapped_source_codes", "SELECT"), ("mapping_candidates", "SELECT"),
                     ("mapping_releases", "SELECT"), ("mapping_decisions", "SELECT, MODIFY")):
        if spark.catalog.tableExists(f"{catalog}.{meta}.{t}"):
            statements.append(f"GRANT {privs} ON TABLE {fq(catalog, meta, t)} TO {grantee}")
        else:
            print(f"  {meta}.{t} does not exist yet; run 30-mapping-candidates / 31-mapping-release, then this notebook again")
for s in statements:
    spark.sql(s)
    print(s)

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2026].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).
