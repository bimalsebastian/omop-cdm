# Databricks notebook source
# MAGIC %md
# MAGIC # Shared configuration
# MAGIC Every notebook in this accelerator starts with `%run ./_config`. It defines the job parameters as widgets,
# MAGIC so the same notebooks run interactively, as Databricks Asset Bundle job tasks, and on serverless compute.
# MAGIC
# MAGIC | Parameter | Default | Meaning |
# MAGIC |---|---|---|
# MAGIC | `catalog` | `main` | Unity Catalog catalog that holds all schemas |
# MAGIC | `cdm_schema` | `omop54` | OMOP CDM v5.4 tables (vocabulary + clinical) |
# MAGIC | `bronze_schema` | `synthea_bronze` | Raw Synthea tables and the landing volume |
# MAGIC | `dq_schema` | `omop54_dq` | Data quality results |
# MAGIC | `landing_volume` | `landing` | UC Volume (in `bronze_schema`) for downloaded CSV files |
# MAGIC | `meta_schema` | `omop54_meta` | Metadata and context: data dictionary, profiles, mapping coverage and worklist, metric views, key maps, mapping review |
# MAGIC | `stage_schema` | `omop54_stage` | STEM staging tables written by the generic loader |
# MAGIC
# MAGIC This replaces the v5.3.1 accelerator's `/tmp/<project>_configs.json` hand-off, which does not work across serverless tasks.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "01 catalog")
dbutils.widgets.text("cdm_schema", "omop54", "02 cdm_schema")
dbutils.widgets.text("bronze_schema", "synthea_bronze", "03 bronze_schema")
dbutils.widgets.text("dq_schema", "omop54_dq", "04 dq_schema")
dbutils.widgets.text("landing_volume", "landing", "05 landing_volume")
dbutils.widgets.text("meta_schema", "omop54_meta", "06 meta_schema")
dbutils.widgets.text("stage_schema", "omop54_stage", "07 stage_schema")

catalog = dbutils.widgets.get("catalog").strip()
cdm_schema = dbutils.widgets.get("cdm_schema").strip()
bronze_schema = dbutils.widgets.get("bronze_schema").strip()
dq_schema = dbutils.widgets.get("dq_schema").strip()
landing_volume = dbutils.widgets.get("landing_volume").strip()
meta_schema = dbutils.widgets.get("meta_schema").strip()
stage_schema = dbutils.widgets.get("stage_schema").strip()

CDM_VERSION = "5.4"


def fq(*parts: str) -> str:
    """Fully qualified, backtick-quoted Unity Catalog name, e.g. fq(catalog, cdm_schema, 'person')."""
    return ".".join("`" + p.replace("`", "``") + "`" for p in parts)


def read_repo_file(relpath: str) -> str:
    """Read a file shipped with the repo/bundle (spec CSVs, DQ checks, source dictionaries).

    Tries the workspace file system first and falls back to the Workspace export API, which is more
    robust on some serverless workspaces where /Workspace file reads intermittently fail.
    """
    import os
    path = os.path.join(os.getcwd(), relpath)
    try:
        with open(path, encoding="utf-8-sig") as fh:
            return fh.read()
    except OSError as e:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.service.workspace import ExportFormat
        api_path = path[len("/Workspace"):] if path.startswith("/Workspace/") else path
        print(f"read_repo_file: file system read failed ({str(e)[:80]}); using the Workspace API for {api_path}")
        with WorkspaceClient().workspace.download(api_path, format=ExportFormat.AUTO) as fh:
            return fh.read().decode("utf-8-sig")


landing_path = f"/Volumes/{catalog}/{bronze_schema}/{landing_volume}"
synthea_landing_path = f"{landing_path}/synthea"
vocab_landing_path = f"{landing_path}/vocab"

print(
    f"catalog={catalog} cdm_schema={cdm_schema} bronze_schema={bronze_schema} dq_schema={dq_schema} meta_schema={meta_schema}\n"
    f"landing volume: {landing_path}"
)
