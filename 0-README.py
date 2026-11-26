# Databricks notebook source
# MAGIC %md 
# MAGIC You may find this series of notebooks at https://github.com/databricks-industry-solutions/omop-cdm. For more information about this solution accelerator, visit https://www.databricks.com/blog/2021/07/19/unlocking-the-power-of-health-data-with-a-modern-data-lakehouse.html.

# COMMAND ----------

# MAGIC %md
# MAGIC # OMOP CDM v5.4 with databricks
# MAGIC In this solution accelerator, we will build a Common Data Model for observational research based on the OMOP CDM v5.4, on databricks lakehouse platform.
# MAGIC <div >
# MAGIC   <img src="https://drive.google.com/uc?export=view&id=1cTlUMLNyuCZFc3H04n9DxB3NxfY86Wkw", width=1500>
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution Overview
# MAGIC 
# MAGIC Observational databases are designed to primarily empower longitudinal studies and differ in both purpose and design from Electronic Medical Records (aimed at supporting clinical practice at the point of care), or claims data that are built for the insurance reimbursement processes. The Common Data Model is designed to address this problem:
# MAGIC 
# MAGIC >The Common Data Model (CDM) can accommodate both administrative claims and EHR, allowing users to generate evidence from a wide variety of sources. It would also support collaborative research across data sources both within and outside the United States, in addition to being manageable for data owners and useful for data users. 
# MAGIC 
# MAGIC One of the most widely used CDMs for observational research is The OMOP Common Data Model.
# MAGIC 
# MAGIC > The OMOP Common Data Model allows for the systematic analysis of disparate observational databases. The concept behind this approach is to transform data contained within those databases into a common format (data model) as well as a common representation (terminologies, vocabularies, coding schemes), and then perform systematic analyses using a library of standard analytic routines that have been written based on the common format. 
# MAGIC 
# MAGIC for more information visit https://www.ohdsi.org/data-standardization/the-common-data-model/
# MAGIC 
# MAGIC OMOP CDM has now been adopted by more than 30 countries with more than 600M unique patient records.
# MAGIC 
# MAGIC <img src="https://ohdsi.github.io/TheBookOfOhdsi/images/OhdsiCommunity/mapOfCollaborators.png" width = 400>
# MAGIC 
# MAGIC 
# MAGIC ### _Why lakehouse_?
# MAGIC The complexity of such healthcare data, data variety, volume and varied data quality, pose computational and organizational challenges. For example, performing cohort studies on longitudinal data requires complex ETL of the raw data to transform the data into a data model that is optimized for such studies and then to perform statistical analysis on the resulting cohorts. Each step of this process currently requires using different technologies for ETL, storage, governance and analysis of the data. Each additional technology adds a new layer of complexity to the process, which reduces efficiency and inhibits collaboration.
# MAGIC 
# MAGIC The lakehouse paradigm, addresses such complexities: It is an architecture that by design brings the best of the two worlds of data warehousing and data lakes together: Data lakes meet the top requirement for healthcare and life sciences organizations to store and manage different data modalities and allow advanced analytics methods to be performed directly on the data where it sits in the cloud. However, datalakes lack the ability for regulatory-grade audits and data versioning. In contrast, data warehouses, which allow for quick access to data and support simple prescriptive analytics (such as simple aggregate statistics on the data), do not support unstructured data nor perform advanced analytics and ML. The lakehouse architecture allows organizations to perform descriptive and predictive analytics on the vast amounts of healthcare data directly on cloud storage where data sits while ensuring regulatory-grade compliance and security.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notebooks
# MAGIC <div >
# MAGIC   <img src="https://drive.google.com/uc?export=view&id=1uqzzhMl148otHL399FRO1G8Sa9l_bohP", width=500>
# MAGIC </div>
# MAGIC 
# MAGIC In this solution accelerator, we provide a few examples to show how the lakehouse paradigm can be leveraged to support OMOP CDM.
# MAGIC 
# MAGIC   1. `README`: This notebook
# MAGIC   2. `RUNME`: Automating the end-to-end workflow 
# MAGIC   3. `0-config`: configuration and setup
# MAGIC   3. `1-data-ingest`: To ingest synthetic records in csv format from cloud to delta bronze layer and create a synthea database
# MAGIC   4. `2-omop54-cdm-setup`: Definitions of the OMOP CDM v5.4 common data model for Delta (DDL), generated from the OHDSI specification with table and column comments
# MAGIC   5. `3-omop_vocab_setup`: create OMOP [vocabulary tables](https://www.ohdsi.org/analytic-tools/athena-standardized-vocabularies/)
# MAGIC   6. `4-omop54-etl-synthea`: Example ETL for transforming synthea resources into OMOP CDM v5.4
# MAGIC   7. `5-analysis/CHF-cohort-building`: Example notebook to create a cohort of patients with Chronic Heart Failure and look at emergency room visit trends by gender and age
# MAGIC   8. `5-analysis/drug-analysis`: Examples for analysis of drug prescription trends
# MAGIC   9. `5-analysis/sample-omop_queries`: Sample SQL queries from OHDSI

# COMMAND ----------

# MAGIC %md
# MAGIC ### What's new in OMOP CDM v5.4
# MAGIC This accelerator now targets **OMOP CDM v5.4** (previously v5.3.1). Compared with v5.3.1, v5.4 adds native support for episode-based analysis such as oncology, links between related records, and a set of new and renamed fields. Source: [OHDSI, Changes v5.3 → v5.4](https://ohdsi.github.io/CommonDataModel/cdm54Changes.html). OHDSI's summary is 3 tables added, 1 removed, 8 fields renamed and 21 fields added.
# MAGIC 
# MAGIC **New tables**
# MAGIC - `EPISODE`: groups lower-level clinical events into clinically meaningful disease phases, outcomes and treatments, for example a cancer disease episode, a line of therapy or a treatment cycle. Episodes can be nested (`episode_parent_id`) and ordered (`episode_number`).
# MAGIC - `EPISODE_EVENT`: links the events that make up an episode (conditions, drugs, procedures, measurements and so on) to that episode.
# MAGIC - `COHORT`: cohort membership now has a standard home in the CDM schema. In v5.3.1 it lived in a separate results schema. `COHORT_DEFINITION` was already part of the CDM and is unchanged.
# MAGIC 
# MAGIC **Removed table**
# MAGIC - `ATTRIBUTE_DEFINITION`.
# MAGIC 
# MAGIC **Linking related records**
# MAGIC - `MEASUREMENT`, `OBSERVATION` and `NOTE` gain `*_event_id` and `*_event_field_concept_id`. A record can now point at the record it relates to in another table, for example a tumour measurement linked to the condition it describes.
# MAGIC 
# MAGIC **New and renamed fields**
# MAGIC 
# MAGIC | Table | Change in v5.4 |
# MAGIC |---|---|
# MAGIC | `PROCEDURE_OCCURRENCE` | + `procedure_end_date`, `procedure_end_datetime` |
# MAGIC | `DEVICE_EXPOSURE` | + `production_id`, `unit_concept_id`, `unit_source_value`, `unit_source_concept_id`; `unique_device_id` widened to varchar(255) |
# MAGIC | `MEASUREMENT` | + `unit_source_concept_id`, `measurement_event_id`, `meas_event_field_concept_id` |
# MAGIC | `OBSERVATION` | + `value_source_value`, `observation_event_id`, `obs_event_field_concept_id` |
# MAGIC | `NOTE` | + `note_event_id`, `note_event_field_concept_id` |
# MAGIC | `LOCATION` | + `country_concept_id`, `country_source_value`, `latitude`, `longitude` |
# MAGIC | `VISIT_OCCURRENCE`, `VISIT_DETAIL` | `admitting_source_*` → `admitted_from_*`; `discharge_to_*` → `discharged_to_*` |
# MAGIC | `VISIT_DETAIL` | `visit_detail_parent_id` → `parent_visit_detail_id` |
# MAGIC | `METADATA` | + `metadata_id` (required), `value_as_number` |
# MAGIC | `CDM_SOURCE` | + `cdm_version_concept_id`; source name, abbreviation, holder, source release date and CDM release date become mandatory |
# MAGIC | `VOCABULARY` | `vocabulary_reference` and `vocabulary_version` become optional |
# MAGIC 
# MAGIC OHDSI released CDM v5.5 in August 2026. It builds on v5.4, and `tools/generate_cdm_ddl.py` can produce a v5.5 DDL from the v5.5 specification when you need it.
# MAGIC 
# MAGIC ### What's new in this accelerator
# MAGIC - **Generated v5.4 DDL with built-in documentation.** `2-omop54-cdm-setup` is generated by `tools/generate_cdm_ddl.py` from the OHDSI v5.4 specification in `tools/ohdsi_cdm_v5.4/` (OHDSI/CommonDataModel commit `b90ae94`). Every one of the 39 tables and 432 columns carries the OHDSI description as a table or column comment, so the model documents itself in the catalog for analysts, Genie and other AI tools. The CDM version is a parameter of the generator.
# MAGIC - **ETL updated for v5.4.** `4-omop54-etl-synthea` writes the new v5.4 columns in v5.4 column order (`MEASUREMENT`, `PROCEDURE_OCCURRENCE`, `CDM_SOURCE`, `METADATA`) and uses the v5.4 visit column names. Provenance fields use the standard Type Concepts that OHDSI ETL-Synthea uses for v5.4, for example 32827 *EHR encounter record* and 32838 *EHR prescription*.
# MAGIC - **Vocabulary load keeps the schema.** `3-omop-vocab-setup` now loads Athena CSVs into the DDL-defined tables instead of replacing them, so the v5.4 types and comments are preserved.
# MAGIC - **New database name.** Tables live in the `OMOP54` database (was `OMOP531`). All notebooks and `RUNME` have been updated.
# MAGIC - **Static conformance check.** `python3 tests/check_cdm_conformance.py` checks the DDL against the OHDSI specification, checks every positional ETL insert against the target table, and flags stale v5.3.1 references. It uses only the Python standard library and needs no Spark.
# MAGIC - **Upgrade notes.** [`UPGRADE_CDM_V54.md`](UPGRADE_CDM_V54.md) lists every change, the type-concept mapping, and the remaining work.
# MAGIC 
# MAGIC **Status:** the v5.4 schema and ETL pass the static conformance check but have not yet been run end to end on a workspace. `EPISODE` and `EPISODE_EVENT` are created but not yet populated by the Synthea ETL. An oncology episode example is the next planned addition (see `UPGRADE_CDM_V54.md`).

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dataset
# MAGIC To simulate health records, we used [Synthea](https://github.com/synthetichealth/synthea) to generate `~90K` synthetic patients, from across the US. You can also access sample raw `csv` files in `/databricks-datasets/ehr/rwe/csv` for 10K patients.
# MAGIC By running `../1-data-ingest` you create the bronze tables based on the pre-simulated synthetic records.

# COMMAND ----------

# MAGIC %md
# MAGIC # LICENSE 

# COMMAND ----------

# MAGIC %md
# MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2021].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).  All included or referenced third party libraries are subject to the licenses set forth below.
# MAGIC 
# MAGIC |Library Name|Library License|Library License URL|Library Source URL| 
# MAGIC | :-: | :-:| :-: | :-:|
# MAGIC |Smolder |Apache-2.0 License| https://github.com/databrickslabs/smolder | https://github.com/databrickslabs/smolder/blob/master/LICENSE|
# MAGIC |Synthea|Apache License 2.0|https://github.com/synthetichealth/synthea/blob/master/LICENSE| https://github.com/synthetichealth/synthea|
# MAGIC | OHDSI/CommonDataModel| Apache License 2.0 | https://github.com/OHDSI/CommonDataModel/blob/master/LICENSE | https://github.com/OHDSI/CommonDataModel |
# MAGIC | OHDSI/ETL-Synthea| Apache License 2.0 | https://github.com/OHDSI/ETL-Synthea/blob/master/LICENSE | https://github.com/OHDSI/ETL-Synthea |
# MAGIC |OHDSI/OMOP-Queries|||https://github.com/OHDSI/OMOP-Queries|
# MAGIC |The Book of OHDSI | Creative Commons Zero v1.0 Universal license.|https://ohdsi.github.io/TheBookOfOhdsi/index.html#license|https://ohdsi.github.io/TheBookOfOhdsi/|
