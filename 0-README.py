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

# COMMAND ----------

# MAGIC %md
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
# MAGIC | Notebook | Job task | What it does |
# MAGIC |---|---|---|
# MAGIC | `_config`, `_transforms` | (included by the notebooks) | Job parameters as widgets; value transforms (NFKC, ICD-10 to OMOP format, Japanese-era dates) used by the ingest |
# MAGIC | `00-setup` | `setup` | Creates the bronze, data quality, metadata and stage schemas and the landing volume |
# MAGIC | `01-download-data` | `download_data` | Copies the public Synthea extract (~90K patients) and the sample OMOP vocabulary into the landing volume |
# MAGIC | `15-ingest-from-dictionary` | `ingest` | Config-driven ingest of any delimited feed into bronze, driven by the source dictionary: encoding, header renames, types and date formats, normalisers, consistent patient sample, schema-drift detection and an ingest log |
# MAGIC | `2-omop54-cdm-setup` | `cdm_setup` (rebuild only) | **Generated** OMOP CDM v5.4 DDL: comments, primary and foreign keys, clustering, OHDSI table properties |
# MAGIC | `3-omop-vocab-setup` | `vocab_setup` (rebuild only) | Loads the vocabulary with tolerant parsing; rows that cannot be parsed go to `vocab_load_rejects` |
# MAGIC | `20-omop54-load` | `load` | **Generic loader.** Runs the source's stage SQL, assigns persistent person and visit ids, resolves concepts (approved mappings, then the vocabulary's `Maps to`), routes every event to the CDM table of its concept's domain through a STEM table, and merges into the CDM. Writes mapping coverage, the unmapped-code worklist and a load reconciliation |
# MAGIC | `22-omop54-derive-eras` | `derive_eras` | `CONDITION_ERA` and `DRUG_ERA` (OHDSI era logic) for the persons whose events changed |
# MAGIC | `11-omop54-oncology-episodes` | `oncology_episodes` | CDM v5.4 oncology `EPISODE` / `EPISODE_EVENT`: disease episodes per cancer site and treatment regimens (lines of therapy), OHDSI Oncology WG conventions |
# MAGIC | `8-omop54-data-quality` | `data_quality` | DQX data quality gate: 402 row-level checks and 52 dataset-level checks generated from the OHDSI spec (DQD categories, including standard and valid concepts, plausible dates and observation periods) |
# MAGIC | `9-omop54-metadata-context` | `metadata_context` | Writes ETL-contributed metadata and context back to Unity Catalog (see [docs/METADATA_AND_CONTEXT.md](docs/METADATA_AND_CONTEXT.md)) |
# MAGIC | `40-privacy-enforcement` | `privacy` | Turns the PHI tags into Unity Catalog column masks (hashed identifiers, year-truncated dates, redacted text) for users outside the PHI group |
# MAGIC | `10-omop54-genie-space` | `genie_space` | Creates or updates a Genie space over the CDM using that context |
# MAGIC | `30-mapping-candidates` | `mapping_candidates` | Proposes candidate standard concepts for the worklist: lexical matches and LLM-suggested terms, always grounded in the vocabulary |
# MAGIC | `5-CHF-cohort-building` | `cohort_chf` | Chronic heart failure cohort and ER visit incidence (Python; was R) |
# MAGIC | `6-drug-analysis` | `drug_analysis` | Drug usage trends and FP-Growth drug co-occurrence (`pyspark.ml`) |
# MAGIC | `7-sample-omop-queries` | `sample_queries` | Sample OHDSI SQL queries |
# MAGIC | `RUNME` | (legacy) | The original classic-cluster job definition. Use the bundle below instead |
# MAGIC
# MAGIC **Mapping review loop** (an app and two small jobs):
# MAGIC
# MAGIC | Component | Resource | What it does |
# MAGIC |---|---|---|
# MAGIC | `apps/mapping_review` | app `omop-mapping-review` | Streamlit Databricks App: a reviewer proposes a mapping for an unmapped code (a candidate, another concept id, or "no standard concept"); a second, different reviewer approves or rejects it |
# MAGIC | `31-mapping-release` | job `omop_mapping_release` | Checks the approved decisions and publishes them as a versioned release (`approved_mappings`, `mapping_releases`), which the next load uses |
# MAGIC | `32-grant-app-access` | job `omop_mapping_app_access` | Grants the app's service principal the minimum access to the mapping tables |
# MAGIC
# MAGIC **Japanese claims example** (second job, `omop_japan_claims_example`; needs the main pipeline's CDM for the vocabulary):
# MAGIC
# MAGIC | Notebook | Job task | What it does |
# MAGIC |---|---|---|
# MAGIC | `12-japan-claims-generate` | `generate_japan_claims` | Generates a synthetic Japanese claims extract: CP932 (Shift-JIS) files with Japanese headers, kanji and kana names, ICD-10 in local formats, Japanese-era dates, suspected diagnoses, Kampo drugs |
# MAGIC | `15`, `20`, `22` | `ingest`, `load`, `derive_eras` | The same generic ingest and loader, driven by `meta/source_dictionaries/japan_claims.json` (CP932, Japanese headers, normalisers) and `sources/japan_claims/stage.sql` (OHDSI JMDC conventions) |
# MAGIC | `3b-copy-vocabulary` | `vocab_copy` (rebuild only) | Fills the vocabulary tables from an already-loaded CDM schema |
# MAGIC | `8`, `9`, `40`, `10`, `30` | `data_quality`, `metadata_context`, `privacy`, `genie_space`, `mapping_candidates` | The same DQ gate, metadata, privacy, Genie and mapping steps, driven by `meta/source_profiles/japan_claims.json` |

# COMMAND ----------

# MAGIC %md
# MAGIC ### Mapping factory scaffolding
# MAGIC The pipeline is built so that a new feed is configuration, not code. A feed is three files (see [`sources/README.md`](sources/README.md)): a **source dictionary** (how to read the files and what each column is), a **stage SQL** file (what each source record means in OMOP terms) and a **source profile** (provenance and context). Everything else is shared:
# MAGIC
# MAGIC | Capability | How |
# MAGIC |---|---|
# MAGIC | Config-driven ingest | `15-ingest-from-dictionary` reads any delimited feed as the dictionary says (encoding, header renames, types and date formats including Japanese eras, NFKC and ICD-10 normalisers) and logs schema drift, normalised values, parse failures, required NULLs and duplicate keys to `meta_schema.ingest_log` |
# MAGIC | STEM staging and domain routing | the stage SQL describes events without choosing the CDM table; `20-omop54-load` resolves each distinct code (approved mappings, then `Maps to`, one-to-many, `Maps to value`, UCUM units) and routes each event by its standard concept's domain (`meta/stem_routing.json`). Unmapped codes are kept with concept 0 in their expected domain, not dropped |
# MAGIC | Persistent ids and incremental loads | person and visit ids come from key maps that survive rebuilds; event ids are deterministic. The CDM is updated with `MERGE` (unchanged rows are not rewritten); `snapshot` feeds also remove rows that are no longer delivered. `cdm_mode=incremental` skips the DDL and vocabulary steps, and eras are re-derived only for persons whose events changed (Delta change data feed) |
# MAGIC | Mapping review loop | worklist → candidates (`30`) → propose and approve in the app (separation of duties) → versioned release (`31`) → next load. The model suggests words; the vocabulary supplies the concept ids. The model endpoint is a parameter, so it can be a gateway-routed external model or left empty |
# MAGIC | Quality and privacy | 52 dataset-level DQD checks next to the 402 row-level DQX checks; PHI tags enforced as column masks; `meta_schema.load_reconciliation` accounts for every staged row |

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

# COMMAND ----------

# MAGIC %md
# MAGIC ### What's new in this accelerator
# MAGIC - **Generated v5.4 DDL with built-in documentation.** `2-omop54-cdm-setup` is generated by `tools/generate_cdm_ddl.py` from the OHDSI v5.4 specification in `tools/ohdsi_cdm_v5.4/` (OHDSI/CommonDataModel commit `b90ae94`). Every one of the 39 tables and 432 columns carries the OHDSI description as a table or column comment, so the model documents itself in the catalog for analysts, Genie and other AI tools. The CDM version is a parameter of the generator.
# MAGIC - **Loader for v5.4.** The generic loader fills the v5.4 columns from `meta/stem_routing.json`, which the conformance check validates against the v5.4 spec. Provenance fields use the standard Type Concepts that OHDSI ETL-Synthea uses for v5.4, for example 32827 *EHR encounter record* and 32838 *EHR prescription*. The Synthea stage SQL maps one visit per encounter, adds devices and allergies, and maps ethnicity (the v5.3.1 ETL compared race with "hispanic").
# MAGIC - **Vocabulary load keeps the schema.** `3-omop-vocab-setup` now loads Athena CSVs into the DDL-defined tables instead of replacing them, so the v5.4 types and comments are preserved.
# MAGIC - **New database name.** Tables live in the `OMOP54` database (was `OMOP531`). All notebooks and `RUNME` have been updated.
# MAGIC - **Static conformance check.** `python3 tests/check_cdm_conformance.py` checks the DDL against the OHDSI specification, every positional CDM insert against the target table, the STEM routing against the spec, and every source's stage SQL against the contract, and flags stale v5.3.1 references. It uses only the Python standard library and needs no Spark.
# MAGIC - **Upgrade notes.** [`UPGRADE_CDM_V54.md`](UPGRADE_CDM_V54.md) lists every change, the type-concept mapping, and the remaining work.
# MAGIC
# MAGIC - **Unity Catalog and serverless.** Everything is a UC managed table in a parameterised `catalog.schema`. Raw files land in a UC Volume. The pipeline runs as a serverless job: no DBFS, no `/tmp` hand-offs, no SparkR, no RDD APIs, and it is ANSI-SQL safe.
# MAGIC - **Databricks Asset Bundle.** `databricks.yml` defines the whole pipeline as one job with parameters (see *Running the accelerator* below).
# MAGIC - **DQX data quality gate.** `8-omop54-data-quality` runs DQX checks generated from the OHDSI spec by `tools/generate_dq_checks.py`, in the OHDSI Data Quality Dashboard categories, and writes results history and quarantine tables. Set `fail_on_error=true` to block a release.
# MAGIC - **ETL-contributed metadata and context.** `9-omop54-metadata-context` writes provenance, live statistics, DQ status, tags (including PHI risk), a data dictionary, mapping coverage, an unmapped source code worklist and metric views back to Unity Catalog. `10-omop54-genie-space` builds a Genie space on top. See [docs/METADATA_AND_CONTEXT.md](docs/METADATA_AND_CONTEXT.md).
# MAGIC
# MAGIC - **Oncology episodes.** `11-omop54-oncology-episodes` populates the new v5.4 `EPISODE` and `EPISODE_EVENT` tables: disease episodes (32528) per person and cancer site and treatment regimens (32531) with lines of therapy, linked to their diagnoses and drug exposures.
# MAGIC - **Source profiles.** A source profile (`meta/source_profiles/*.json`) describes each feed: its data dictionary, its stage SQL and the provenance of each CDM table. Adding a feed means adding a dictionary, a stage SQL file and a profile; see *Mapping factory scaffolding* above.
# MAGIC - **Japanese claims example.** A second job runs a synthetic Japanese claims feed through the same pipeline into its own CDM schema (see the table above).
# MAGIC
# MAGIC **Status:** tested end to end on a serverless, Unity Catalog workspace with synthetic data only. Full Synthea extract (87,920 patients, 4.2M visits, 30.7M measurements): all 17 pipeline tasks pass; the generic loader takes about 7 minutes and the whole rebuild about 42 minutes. Synthetic Japanese claims: rebuild, then an incremental delivery with 500 new members (existing person, visit and event ids unchanged, 14,971 rows inserted, eras re-derived for 411 persons), then an unchanged delivery (0 rows changed), with column masks in place. The 52 dataset-level DQD checks pass on both CDMs; the only error-level failures are 3 known gaps in the 2021 sample vocabulary. The mapping review app, candidates, release and grants are deployed; an end-to-end approval needs two signed-in reviewers and has not been exercised yet.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dataset
# MAGIC To simulate health records, we used [Synthea](https://github.com/synthetichealth/synthea) to generate `~90K` synthetic patients, from across the US. You can also access sample raw `csv` files in `/databricks-datasets/ehr/rwe/csv` for 10K patients.
# MAGIC `15-ingest-from-dictionary` creates the bronze tables from the pre-simulated synthetic records.
# MAGIC ___
# MAGIC
# MAGIC &copy; 2022 Databricks, Inc. All rights reserved. The source in this notebook is provided subject to the Databricks License [https://databricks.com/db-license-source].  All included or referenced third party libraries are subject to the licenses set forth below.
# MAGIC
# MAGIC |Library Name|Library License|Library License URL|Library Source URL| 
# MAGIC | :-: | :-:| :-: | :-:|
# MAGIC |Smolder |Apache-2.0 License| https://github.com/databrickslabs/smolder | https://github.com/databrickslabs/smolder/blob/master/LICENSE|
# MAGIC |Synthea|Apache License 2.0|https://github.com/synthetichealth/synthea/blob/master/LICENSE| https://github.com/synthetichealth/synthea|
# MAGIC | OHDSI/CommonDataModel| Apache License 2.0 | https://github.com/OHDSI/CommonDataModel/blob/main/DESCRIPTION | https://github.com/OHDSI/CommonDataModel |
# MAGIC | OHDSI/ETL-Synthea| Apache License 2.0 | https://github.com/OHDSI/ETL-Synthea/blob/master/LICENSE | https://github.com/OHDSI/ETL-Synthea |
# MAGIC |OHDSI/OMOP-Queries|||https://github.com/OHDSI/OMOP-Queries|
# MAGIC |The Book of OHDSI | Creative Commons Zero v1.0 Universal license.|https://ohdsi.github.io/TheBookOfOhdsi/index.html#license|https://ohdsi.github.io/TheBookOfOhdsi/|

# COMMAND ----------

# MAGIC %md
# MAGIC ### Running the accelerator
# MAGIC Requirements: a workspace with Unity Catalog and serverless jobs, an existing catalog where you can create schemas, and the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/).
# MAGIC
# MAGIC ```bash
# MAGIC # deploy the job (once per change)
# MAGIC databricks bundle deploy -p <profile> --var catalog=<catalog>
# MAGIC # run it; patient_sample_pct=10 gives a quick ~9K patient test run
# MAGIC databricks bundle run omop_cdm_pipeline -p <profile> --var catalog=<catalog> --var patient_sample_pct=10
# MAGIC ```
# MAGIC
# MAGIC Parameters (bundle variables and job parameters): `catalog`, `cdm_schema` (`omop54`), `bronze_schema` (`synthea_bronze`), `dq_schema` (`omop54_dq`), `meta_schema` (`omop54_meta`), `stage_schema` (`omop54_stage`), `landing_volume` (`landing`), `patient_sample_pct` (`100`), `cdm_mode` (`rebuild`), `fail_on_error` (`false`), `data_origin` (`synthetic`), `llm_endpoint` (`databricks-claude-sonnet-5-5`; empty for lexical candidates only), `phi_group` (`omop_phi_readers`).
# MAGIC
# MAGIC `cdm_mode=rebuild` drops and recreates the `cdm_schema` and reloads the vocabulary before loading; ids still come from the persistent key maps in `meta_schema`, so they are the same as before. `cdm_mode=incremental` merges the current delivery into the existing CDM:
# MAGIC
# MAGIC ```bash
# MAGIC databricks bundle run omop_cdm_pipeline -p <profile> --var catalog=<catalog> --params cdm_mode=incremental
# MAGIC ```
# MAGIC
# MAGIC **Mapping review loop.** After a run, `meta_schema.unmapped_source_codes` lists the codes without a standard concept and `meta_schema.mapping_candidates` the proposals. Start the app, grant it access once, review, then publish and reload:
# MAGIC
# MAGIC ```bash
# MAGIC databricks bundle run mapping_review -p <profile> --var catalog=<catalog>            # start the app
# MAGIC databricks bundle run omop_mapping_app_access -p <profile> --var catalog=<catalog>   # once, after the first run
# MAGIC databricks bundle run omop_mapping_release -p <profile> --var catalog=<catalog>      # publish approved mappings
# MAGIC databricks bundle run omop_cdm_pipeline -p <profile> --var catalog=<catalog> --params cdm_mode=incremental
# MAGIC ```
# MAGIC
# MAGIC **Vocabulary.** The bundled sample vocabulary is a December 2021 Athena extract. It predates the v5.4 Type Concept refresh, so the data quality gate reports the type concepts used by the v5.4 ETL (for example 32827, 32838, 32882) and the CDM version concept 756265 as missing from `CONCEPT`. For real work, download a current vocabulary bundle from [Athena](https://athena.ohdsi.org) and upload the files to `<landing volume>/vocab/` (tab-separated Athena files are detected automatically), then run with `download_vocab=false`.
# MAGIC
# MAGIC **Checks without a workspace.** `python3 tests/check_cdm_conformance.py` validates the DDL against the OHDSI spec and every ETL insert against the target table (count, names and order). CI runs it on every pull request (`.github/workflows/ci-static-checks.yml`), together with a check that the generated DDL and DQ checks are up to date.
# MAGIC
# MAGIC The cost associated with running the accelerator is the user's responsibility.
