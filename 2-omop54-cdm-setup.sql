-- Databricks notebook source
-- MAGIC %md
-- MAGIC You may find this series of notebooks at https://github.com/databricks-industry-solutions/omop-cdm. For more information about this solution accelerator, visit https://www.databricks.com/blog/2021/07/19/unlocking-the-power-of-health-data-with-a-modern-data-lakehouse.html.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Create OMOP CDM v5.4 Lakehouse
-- MAGIC This notebook contains DDLs for the OMOP CDM v5.4 tables, as described [here](https://ohdsi.github.io/CommonDataModel/cdm54.html).
-- MAGIC
-- MAGIC <img src="https://ohdsi.github.io/TheBookOfOhdsi/images/CommonDataModel/cdmDiagram.png" width=30%\>
-- MAGIC
-- MAGIC **Generated file. Do not edit by hand.** It is produced by `tools/generate_cdm_ddl.py` from the OHDSI specification (OHDSI/CommonDataModel commit b90ae94, see tools/ohdsi_cdm_v5.4/SOURCE.md). Table and column comments come from the OHDSI table descriptions and user guidance, so the CDM documents itself in the catalog.
-- MAGIC
-- MAGIC The tables are grouped as follows:
-- MAGIC
-- MAGIC - **Standardized vocabularies:** CONCEPT, VOCABULARY, DOMAIN, CONCEPT_CLASS, CONCEPT_RELATIONSHIP, RELATIONSHIP, CONCEPT_SYNONYM, CONCEPT_ANCESTOR, SOURCE_TO_CONCEPT_MAP, DRUG_STRENGTH
-- MAGIC - **Standardized metadata:** CDM_SOURCE, METADATA
-- MAGIC - **Standardized clinical data:** PERSON, OBSERVATION_PERIOD, VISIT_OCCURRENCE, VISIT_DETAIL, CONDITION_OCCURRENCE, DRUG_EXPOSURE, PROCEDURE_OCCURRENCE, DEVICE_EXPOSURE, MEASUREMENT, OBSERVATION, DEATH, NOTE, NOTE_NLP, SPECIMEN, FACT_RELATIONSHIP
-- MAGIC - **Standardized health system:** LOCATION, CARE_SITE, PROVIDER
-- MAGIC - **Standardized health economics:** PAYER_PLAN_PERIOD, COST
-- MAGIC - **Standardized derived elements:** CONDITION_ERA, DRUG_ERA, DOSE_ERA, EPISODE, EPISODE_EVENT
-- MAGIC - **Cohort tables:** COHORT, COHORT_DEFINITION

-- COMMAND ----------

-- DBTITLE 1,initial configurations
-- MAGIC %python
-- MAGIC import json
-- MAGIC
-- MAGIC project_name='omop-cdm-100K'
-- MAGIC omop_version="OMOP54"
-- MAGIC
-- MAGIC with open(f'/tmp/{project_name}_configs.json','r') as f:
-- MAGIC     paths = json.load(f)
-- MAGIC     base_path = paths['base_path']
-- MAGIC     delta_path = paths['delta_path']
-- MAGIC
-- MAGIC delta_bronze_path = f'{delta_path}/bronze'
-- MAGIC delta_silver_path = f'{delta_path}/silver/{omop_version}'
-- MAGIC
-- MAGIC print(f"{omop_version} database tables will be stored in {delta_silver_path}")

-- COMMAND ----------

-- DBTITLE 0,Drop Existing Database
-- MAGIC %python
-- MAGIC sql(f"DROP DATABASE IF EXISTS {omop_version} CASCADE;")
-- MAGIC sql(f"CREATE DATABASE IF NOT EXISTS {omop_version} LOCATION '{delta_silver_path}'")
-- MAGIC sql(f"USE {omop_version};")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Create OMOP CDM v5.4 tables

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Standardized vocabularies

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONCEPT
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONCEPT (
  concept_id LONG COMMENT 'A unique identifier for each Concept across all domains.',
  concept_name STRING COMMENT 'An unambiguous, meaningful and descriptive name for the Concept.',
  domain_id STRING COMMENT 'A foreign key to the [DOMAIN](https://ohdsi.github.io/CommonDataModel/cdm54.html#domain) table the Concept belongs to.',
  vocabulary_id STRING COMMENT 'A foreign key to the [VOCABULARY](https://ohdsi.github.io/CommonDataModel/cdm54.html#vocabulary) table indicating from which source the Concept has been adapted.',
  concept_class_id STRING COMMENT 'The attribute or concept class of the Concept. Examples are \'Clinical Drug\', \'Ingredient\', \'Clinical Finding\' etc.',
  standard_concept STRING COMMENT 'This flag determines where a Concept is a Standard Concept, i.e. is used in the data, a Classification Concept, or a non-standard Source Concept. The allowable values are \'S\' (Standard Concept) and \'C\' (Classification Concept), otherwise the content is NULL.',
  concept_code STRING COMMENT 'The concept code represents the identifier of the Concept in the source vocabulary, such as SNOMED-CT concept IDs, RxNorm RXCUIs etc. Note that concept codes are not unique across vocabularies.',
  valid_start_date DATE COMMENT 'The date when the Concept was first recorded. The default value is 1-Jan-1970, meaning, the Concept has no (known) date of inception.',
  valid_end_date DATE COMMENT 'The date when the Concept became invalid because it was deleted or superseded (updated) by a new concept. The default value is 31-Dec-2099, meaning, the Concept is valid until it becomes deprecated.',
  invalid_reason STRING COMMENT 'Reason the Concept was invalidated. Possible values are D (deleted), U (replaced with an update) or NULL when valid_end_date has the default value.'
) USING DELTA
COMMENT 'The Standardized Vocabularies contains records, or Concepts, that uniquely identify each fundamental unit of meaning used to express clinical information in all domain tables of the CDM. Concepts are derived from vocabularies, which represent clinical information across a domain (e.g. conditions, drugs, procedures) through the use of codes and associated descriptions. Some Concepts are designated Standard Concepts, meaning these Concepts can be used as normative expressions of a clinical entity within the OMOP Common Data Model and standardized analytics. Each Standard Concept belongs to one Domain, which defines the location where the Concept would be expected to occur within the data tables of the CDM. Concepts can represent broad categories (\'Cardiovascular disease\'), detailed clinical elements (\'Myocardial infarction of the anterolateral wall\'), or modifying characteristics and attributes that define Concepts at various levels of detail (severity of a disease, associated morphol...';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### VOCABULARY
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#vocabulary)

-- COMMAND ----------

CREATE OR REPLACE TABLE VOCABULARY (
  vocabulary_id STRING COMMENT 'A unique identifier for each Vocabulary, such as ICD9CM, SNOMED, Visit.',
  vocabulary_name STRING COMMENT 'The name describing the vocabulary, for example, International Classification of Diseases, Ninth Revision, Clinical Modification, Volume 1 and 2 (NCHS) etc.',
  vocabulary_reference STRING COMMENT 'External reference to documentation or available download of the about the vocabulary.',
  vocabulary_version STRING COMMENT 'Version of the Vocabulary as indicated in the source.',
  vocabulary_concept_id LONG COMMENT 'A Concept that represents the Vocabulary the VOCABULARY record belongs to.'
) USING DELTA
COMMENT 'The VOCABULARY table includes a list of the Vocabularies integrated from various sources or created de novo in OMOP CDM. This reference table contains a single record for each Vocabulary and includes a descriptive name and other associated attributes for the Vocabulary.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DOMAIN
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#domain)

-- COMMAND ----------

CREATE OR REPLACE TABLE DOMAIN (
  domain_id STRING COMMENT 'A unique key for each domain.',
  domain_name STRING COMMENT 'The name describing the Domain, e.g. Condition, Procedure, Measurement etc.',
  domain_concept_id LONG COMMENT 'A Concept representing the Domain Concept the DOMAIN record belongs to.'
) USING DELTA
COMMENT 'The DOMAIN table includes a list of OMOP-defined Domains to which the Concepts of the Standardized Vocabularies can belong. A Domain represents a clinical definition whereby we assign matching Concepts for the standardized fields in the CDM tables. For example, the Condition Domain contains Concepts that describe a patient condition, and these Concepts can only be used in the condition_concept_id field of the CONDITION_OCCURRENCE and CONDITION_ERA tables. This reference table is populated with a single record for each Domain, including a Domain ID and a descriptive name for every Domain.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONCEPT_CLASS
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_class)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONCEPT_CLASS (
  concept_class_id STRING COMMENT 'A unique key for each class.',
  concept_class_name STRING COMMENT 'The name describing the Concept Class, e.g. Clinical Finding, Ingredient, etc.',
  concept_class_concept_id LONG COMMENT 'A Concept that represents the Concept Class.'
) USING DELTA
COMMENT 'The CONCEPT_CLASS table includes semantic categories that reference the source structure of each Vocabulary. Concept Classes represent so-called horizontal (e.g. MedDRA, RxNorm) or vertical levels (e.g. SNOMED) of the vocabulary structure. Vocabularies without any Concept Classes, such as HCPCS, use the vocabulary_id as the Concept Class. This reference table is populated with a single record for each Concept Class, which includes a Concept Class ID and a fully specified Concept Class name.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONCEPT_RELATIONSHIP
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_relationship)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONCEPT_RELATIONSHIP (
  concept_id_1 LONG,
  concept_id_2 LONG,
  relationship_id STRING COMMENT 'The relationship between CONCEPT_ID_1 and CONCEPT_ID_2. Please see the [Vocabulary Conventions](https://ohdsi.github.io/CommonDataModel/dataModelConventions.html#concept_relationships). for more information.',
  valid_start_date DATE COMMENT 'The date when the relationship is first recorded.',
  valid_end_date DATE COMMENT 'The date when the relationship is invalidated.',
  invalid_reason STRING COMMENT 'Reason the relationship was invalidated. Possible values are \'D\' (deleted), \'U\' (updated) or NULL.'
) USING DELTA
COMMENT 'The CONCEPT_RELATIONSHIP table contains records that define relationships between any two Concepts and the nature or type of the relationship. This table captures various types of relationships, including hierarchical, associative, and other semantic connections, enabling comprehensive analysis and interpretation of clinical concepts. Every kind of relationship is defined in the RELATIONSHIP table.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### RELATIONSHIP
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#relationship)

-- COMMAND ----------

CREATE OR REPLACE TABLE RELATIONSHIP (
  relationship_id STRING COMMENT 'The type of relationship captured by the relationship record.',
  relationship_name STRING,
  is_hierarchical STRING COMMENT 'Defines whether a relationship defines concepts into classes or hierarchies. Values are 1 for hierarchical relationship or 0 if not.',
  defines_ancestry STRING COMMENT 'Defines whether a hierarchical relationship contributes to the concept_ancestor table. These are subsets of the hierarchical relationships. Valid values are 1 or 0.',
  reverse_relationship_id STRING COMMENT 'The identifier for the relationship used to define the reverse relationship between two concepts.',
  relationship_concept_id LONG COMMENT 'A foreign key that refers to an identifier in the [CONCEPT](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept) table for the unique relationship concept.'
) USING DELTA
COMMENT 'The RELATIONSHIP table provides a reference list of all types of relationships that can be used to associate any two Concepts in the CONCEPT_RELATIONSHIP table, the respective reverse relationships, and their hierarchical characteristics. Note, that Concepts representing relationships between the clinical facts, used for filling in the FACT_RELATIONSHIP table are stored in the CONCEPT table and belong to the Relationship Domain.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONCEPT_SYNONYM
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_synonym)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONCEPT_SYNONYM (
  concept_id LONG,
  concept_synonym_name STRING,
  language_concept_id LONG
) USING DELTA
COMMENT 'The CONCEPT_SYNONYM table captures alternative terms, synonyms, and translations of Concept Name into various languages linked to specific concepts, providing users with a comprehensive view of how Concepts may be expressed or referenced.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONCEPT_ANCESTOR
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_ancestor)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONCEPT_ANCESTOR (
  ancestor_concept_id LONG COMMENT 'The Concept Id for the higher-level concept that forms the ancestor in the relationship.',
  descendant_concept_id LONG COMMENT 'The Concept Id for the lower-level concept that forms the descendant in the relationship.',
  min_levels_of_separation LONG COMMENT 'The minimum separation in number of levels of hierarchy between ancestor and descendant concepts. This is an attribute that is used to simplify hierarchic analysis.',
  max_levels_of_separation LONG COMMENT 'The maximum separation in number of levels of hierarchy between ancestor and descendant concepts. This is an attribute that is used to simplify hierarchic analysis.'
) USING DELTA
COMMENT 'The CONCEPT_ANCESTOR table is designed to simplify observational analysis by providing the complete hierarchical relationships between Concepts. Only direct parent-child relationships between Concepts are stored in the CONCEPT_RELATIONSHIP table. To determine higher-level ancestry connections, all individual direct relationships would have to be navigated at analysis time. The CONCEPT_ANCESTOR table includes records for all parent-child relationships, as well as grandparent-grandchild relationships and those of any other level of lineage for Standard or Classification concepts. Using the CONCEPT_ANCESTOR table allows for querying for all descendants of a hierarchical concept, and the other way around. For example, drug ingredients and drug products, beneath them in the hierarchy, are all descendants of a drug class ancestor. This table is entirely derived from the CONCEPT, CONCEPT_RELATIONSHIP, and RELATIONSHIP tables.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### SOURCE_TO_CONCEPT_MAP
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#source_to_concept_map)

-- COMMAND ----------

CREATE OR REPLACE TABLE SOURCE_TO_CONCEPT_MAP (
  source_code STRING COMMENT 'The source code being translated into a Standard Concept.',
  source_concept_id LONG COMMENT 'A foreign key to the Source Concept that is being translated into a Standard Concept.',
  source_vocabulary_id STRING COMMENT 'A foreign key to the VOCABULARY table defining the vocabulary of the source code that is being translated to a Standard Concept.',
  source_code_description STRING COMMENT 'An optional description for the source code. This is included as a convenience to compare the description of the source code to the name of the concept.',
  target_concept_id LONG COMMENT 'The target Concept to which the source code is being mapped.',
  target_vocabulary_id STRING COMMENT 'The Vocabulary of the target Concept.',
  valid_start_date DATE COMMENT 'The date when the mapping instance was first recorded.',
  valid_end_date DATE COMMENT 'The date when the mapping instance became invalid because it was deleted or superseded (updated) by a new relationship. Default value is 31-Dec-2099.',
  invalid_reason STRING COMMENT 'Reason the mapping instance was invalidated. Possible values are D (deleted), U (replaced with an update) or NULL when valid_end_date has the default value.'
) USING DELTA
COMMENT 'The source to concept map table is recommended for use in ETL processes to maintain local source codes which are not available as Concepts in the Standardized Vocabularies, and to establish mappings for each source code into a Standard Concept as target_concept_ids that can be used to populate the Common Data Model tables. The SOURCE_TO_CONCEPT_MAP table is no longer populated with content within the Standardized Vocabularies published to the OMOP community. **There are OHDSI tools to help you populate this table; [Usagi](https://github.com/OHDSI/Usagi) and [Perseus](https://github.com/ohdsi/Perseus). You can read more about OMOP vocabulary mapping in [The Book of OHDSI Chapter 6.3](https://ohdsi.github.io/TheBookOfOhdsi/ExtractTransformLoad.html#step-2-create-the-code-mappings).**';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DRUG_STRENGTH
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_strength)

-- COMMAND ----------

CREATE OR REPLACE TABLE DRUG_STRENGTH (
  drug_concept_id LONG COMMENT 'The Concept representing the Branded Drug or Clinical Drug Product.',
  ingredient_concept_id LONG COMMENT 'The Concept representing the active ingredient contained within the drug product.',
  amount_value DOUBLE COMMENT 'The numeric value or the amount of active ingredient contained within the drug product.',
  amount_unit_concept_id LONG COMMENT 'The Concept representing the Unit of measure for the amount of active ingredient contained within the drug product.',
  numerator_value DOUBLE COMMENT 'The concentration of the active ingredient contained within the drug product.',
  numerator_unit_concept_id LONG COMMENT 'The Concept representing the Unit of measure for the concentration of active ingredient.',
  denominator_value DOUBLE COMMENT 'The amount of total liquid (or other divisible product, such as ointment, gel, spray, etc.).',
  denominator_unit_concept_id LONG COMMENT 'The Concept representing the denominator unit for the concentration of active ingredient.',
  box_size LONG COMMENT 'The number of units of Clinical Branded Drug or Quantified Clinical or Branded Drug contained in a box as dispensed to the patient.',
  valid_start_date DATE COMMENT 'The date when the Concept was first recorded. The default value is 1-Jan-1970.',
  valid_end_date DATE COMMENT 'The date when then Concept became invalid.',
  invalid_reason STRING COMMENT 'Reason the concept was invalidated. Possible values are D (deleted), U (replaced with an update) or NULL when valid_end_date has the default value.'
) USING DELTA
COMMENT 'The DRUG_STRENGTH table contains structured content about the amount or concentration and associated units of a specific ingredient contained within a particular drug product. This table is supplemental information to support standardized analysis of drug utilization.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Standardized metadata

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CDM_SOURCE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#cdm_source)

-- COMMAND ----------

CREATE OR REPLACE TABLE CDM_SOURCE (
  cdm_source_name STRING COMMENT 'The name of the CDM instance.',
  cdm_source_abbreviation STRING COMMENT 'The abbreviation of the CDM instance.',
  cdm_holder STRING COMMENT 'The holder of the CDM instance.',
  source_description STRING COMMENT 'The description of the CDM instance.',
  source_documentation_reference STRING COMMENT 'Refers to a publication or web resource describing the source data, e.g. a data dictionary.',
  cdm_etl_reference STRING COMMENT 'Version of the ETL script used. e.g. link to the Git release',
  source_release_date DATE COMMENT 'The date the data was extracted from the source system. In some systems that is the same as the date the ETL was run. Typically the latest even date in the source is on the source_release_date.',
  cdm_release_date DATE COMMENT 'The date the ETL script was completed. Typically this is after the source_release_date.',
  cdm_version STRING COMMENT 'Version of the OMOP CDM used as string. e.g. v5.4',
  cdm_version_concept_id LONG COMMENT 'The Concept Id representing the version of the CDM.',
  vocabulary_version STRING COMMENT 'Version of the OMOP standardised vocabularies loaded'
) USING DELTA
COMMENT 'The CDM_SOURCE table contains detail about the source database and the process used to transform the data into the OMOP Common Data Model.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### METADATA
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#metadata)

-- COMMAND ----------

CREATE OR REPLACE TABLE METADATA (
  metadata_id LONG COMMENT 'The unique key given to a Metadata record.',
  metadata_concept_id LONG,
  metadata_type_concept_id LONG,
  name STRING,
  value_as_string STRING,
  value_as_concept_id LONG,
  value_as_number DOUBLE COMMENT 'This is the numerical value of the result of the Metadata, if applicable and available. It is not expected that all Metadata will have numeric results, rather, this field is here to house values should they exist.',
  metadata_date DATE,
  metadata_datetime TIMESTAMP
) USING DELTA
COMMENT 'The METADATA table contains metadata information about a dataset that has been transformed to the OMOP Common Data Model.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Standardized clinical data

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### PERSON
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#person)

-- COMMAND ----------

CREATE OR REPLACE TABLE PERSON (
  person_id LONG COMMENT 'It is assumed that every person with a different unique identifier is in fact a different person and should be treated independently.',
  gender_concept_id LONG COMMENT 'This field is meant to capture the biological sex at birth of the Person. This field should not be used to study gender identity issues.',
  year_of_birth LONG COMMENT 'Compute age using year_of_birth.',
  month_of_birth LONG,
  day_of_birth LONG,
  birth_datetime TIMESTAMP,
  race_concept_id LONG COMMENT 'This field captures race or ethnic background of the person.',
  ethnicity_concept_id LONG COMMENT 'This field captures Ethnicity as defined by the Office of Management and Budget (OMB) of the US Government: it distinguishes only between "Hispanic" and "Not Hispanic". Races and ethnic backgrounds are not stored here.',
  location_id LONG COMMENT 'The location refers to the physical address of the person. This field should capture the last known location of the person.',
  provider_id LONG COMMENT 'The Provider refers to the last known primary care provider (General Practitioner).',
  care_site_id LONG COMMENT 'The Care Site refers to where the Provider typically provides the primary care.',
  person_source_value STRING COMMENT 'Use this field to link back to persons in the source data. This is typically used for error checking of ETL logic.',
  gender_source_value STRING COMMENT 'This field is used to store the biological sex of the person from the source data. It is not intended for use in standard analytics but for reference only.',
  gender_source_concept_id LONG COMMENT 'Due to the small number of options, this tends to be zero.',
  race_source_value STRING COMMENT 'This field is used to store the race of the person from the source data. It is not intended for use in standard analytics but for reference only.',
  race_source_concept_id LONG COMMENT 'Due to the small number of options, this tends to be zero.',
  ethnicity_source_value STRING COMMENT 'This field is used to store the ethnicity of the person from the source data. It is not intended for use in standard analytics but for reference only.',
  ethnicity_source_concept_id LONG COMMENT 'Due to the small number of options, this tends to be zero.'
) USING DELTA
COMMENT 'This table serves as the central identity management for all Persons in the database. It contains records that uniquely identify each person or patient, and some demographic information.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### OBSERVATION_PERIOD
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#observation_period)

-- COMMAND ----------

CREATE OR REPLACE TABLE OBSERVATION_PERIOD (
  observation_period_id LONG COMMENT 'A Person can have multiple discrete Observation Periods which are identified by the Observation_Period_Id.',
  person_id LONG COMMENT 'The Person ID of the PERSON record for which the Observation Period is recorded.',
  observation_period_start_date DATE COMMENT 'Use this date to determine the start date of the Observation Period.',
  observation_period_end_date DATE COMMENT 'Use this date to determine the end date of the period for which we can assume that all events for a Person are recorded.',
  period_type_concept_id LONG COMMENT 'This field can be used to determine the provenance of the Observation Period as in whether the period was determined from an insurance enrollment file, EHR healthcare encounters, or other sources.'
) USING DELTA
COMMENT 'This table contains records which define spans of time during which two conditions are expected to hold: (i) Clinical Events that happened to the Person are recorded in the Event tables, and (ii) absence of records indicate such Events did not occur during this span of time.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### VISIT_OCCURRENCE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_occurrence)

-- COMMAND ----------

CREATE OR REPLACE TABLE VISIT_OCCURRENCE (
  visit_occurrence_id LONG COMMENT 'Use this to identify unique interactions between a person and the health care system. This identifier links across the other CDM event tables to associate events with a visit.',
  person_id LONG,
  visit_concept_id LONG COMMENT 'This field contains a concept id representing the kind of visit, like inpatient or outpatient. All concepts in this field should be standard and belong to the Visit domain.',
  visit_start_date DATE COMMENT 'For inpatient visits, the start date is typically the admission date. For outpatient visits the start date and end date will be the same.',
  visit_start_datetime TIMESTAMP,
  visit_end_date DATE COMMENT 'For inpatient visits the end date is typically the discharge date. If a Person is still an inpatient in the hospital at the time of the data extract and does not have a visit_end_date, then set the visit_end_date to the date of the data pull.',
  visit_end_datetime TIMESTAMP COMMENT 'If a Person is still an inpatient in the hospital at the time of the data extract and does not have a visit_end_datetime, then set the visit_end_datetime to the datetime of the data pull.',
  visit_type_concept_id LONG COMMENT 'Use this field to understand the provenance of the visit record, or where the record comes from.',
  provider_id LONG COMMENT 'There will only be one provider per visit record and the ETL document should clearly state how they were chosen (attending, admitting, etc.). If there are multiple providers associated with a visit in the source, this can be reflected in the event tables (CONDITION_OCCURRENCE, PROCEDURE_OCCURRENCE, etc.) or in the VISIT_DETAIL table.',
  care_site_id LONG COMMENT 'This field provides information about the Care Site where the Visit took place.',
  visit_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the kind of visit that took place (inpatient, outpatient, emergency, etc.)',
  visit_source_concept_id LONG,
  admitted_from_concept_id LONG COMMENT 'Use this field to determine where the patient was admitted from. This concept is part of the visit domain and can indicate if a patient was admitted to the hospital from a long-term care facility, for example.',
  admitted_from_source_value STRING,
  discharged_to_concept_id LONG COMMENT 'Use this field to determine where the patient was discharged to after a visit. This concept is part of the visit domain and can indicate if a patient was transferred to another hospital or sent to a long-term care facility, for example. It is assumed that a person is discharged to home therefore there is not a standard concept id for "home". Use concept id = 0 when a person is discharged to home.',
  discharged_to_source_value STRING,
  preceding_visit_occurrence_id LONG COMMENT 'Use this field to find the visit that occurred for the person prior to the given visit. There could be a few days or a few years in between.'
) USING DELTA
COMMENT 'This table contains Events where Persons engage with the healthcare system for a duration of time. They are often also called "Encounters". Visits are defined by a configuration of circumstances under which they occur, such as (i) whether the patient comes to a healthcare institution, the other way around, or the interaction is remote, (ii) whether and what kind of trained medical staff is delivering the service during the Visit, and (iii) whether the Visit is transient or for a longer period involving a stay in bed.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### VISIT_DETAIL
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_detail)

-- COMMAND ----------

CREATE OR REPLACE TABLE VISIT_DETAIL (
  visit_detail_id LONG COMMENT 'Use this to identify unique interactions between a person and the health care system. This identifier links across the other CDM event tables to associate events with a visit detail.',
  person_id LONG,
  visit_detail_concept_id LONG COMMENT 'This field contains a concept id representing the kind of visit detail, like inpatient or outpatient. All concepts in this field should be standard and belong to the Visit domain.',
  visit_detail_start_date DATE COMMENT 'This is the date of the start of the encounter. This may or may not be equal to the date of the Visit the Visit Detail is associated with.',
  visit_detail_start_datetime TIMESTAMP,
  visit_detail_end_date DATE COMMENT 'This the end date of the patient-provider interaction. If a Person is still an inpatient in the hospital at the time of the data extract and does not have a visit_end_date, then set the visit_end_date to the date of the data pull.',
  visit_detail_end_datetime TIMESTAMP COMMENT 'If a Person is still an inpatient in the hospital at the time of the data extract and does not have a visit_end_datetime, then set the visit_end_datetime to the datetime of the data pull.',
  visit_detail_type_concept_id LONG COMMENT 'Use this field to understand the provenance of the visit detail record, or where the record comes from.',
  provider_id LONG COMMENT 'There will only be one provider per **visit** record and the ETL document should clearly state how they were chosen (attending, admitting, etc.). This is a typical reason for leveraging the VISIT_DETAIL table as even though each VISIT_DETAIL record can only have one provider, there is no limit to the number of VISIT_DETAIL records that can be associated to a VISIT_OCCURRENCE record.',
  care_site_id LONG COMMENT 'This field provides information about the Care Site where the Visit Detail took place.',
  visit_detail_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the kind of visit detail that took place (inpatient, outpatient, emergency, etc.)',
  visit_detail_source_concept_id LONG,
  admitted_from_concept_id LONG COMMENT 'Use this field to determine where the patient was admitted from. This concept is part of the visit domain and can indicate if a patient was admitted to the hospital from a long-term care facility, for example.',
  admitted_from_source_value STRING,
  discharged_to_source_value STRING,
  discharged_to_concept_id LONG COMMENT 'Use this field to determine where the patient was discharged to after a visit. This concept is part of the visit domain and can indicate if a patient was transferred to another hospital or sent to a long-term care facility, for example. It is assumed that a person is discharged to home therefore there is not a standard concept id for "home". Use concept id = 0 when a person is discharged to home.',
  preceding_visit_detail_id LONG COMMENT 'Use this field to find the visit detail that occurred for the person prior to the given visit detail record. There could be a few days or a few years in between.',
  parent_visit_detail_id LONG COMMENT 'Use this field to find the visit detail that subsumes the given visit detail record. This is used in the case that a visit detail record needs to be nested beyond the VISIT_OCCURRENCE/VISIT_DETAIL relationship.',
  visit_occurrence_id LONG COMMENT 'Use this field to link the VISIT_DETAIL record to its VISIT_OCCURRENCE.'
) USING DELTA
COMMENT 'The VISIT_DETAIL table is an optional table used to represents details of each record in the parent VISIT_OCCURRENCE table. A good example of this would be the movement between units in a hospital during an inpatient stay or claim lines associated with a one insurance claim. For every record in the VISIT_OCCURRENCE table there may be 0 or more records in the VISIT_DETAIL table with a 1:n relationship where n may be 0. The VISIT_DETAIL table is structurally very similar to VISIT_OCCURRENCE table and belongs to the visit domain.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONDITION_OCCURRENCE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_occurrence)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONDITION_OCCURRENCE (
  condition_occurrence_id LONG COMMENT 'The unique key given to a condition record for a person. Refer to the ETL for how duplicate conditions during the same visit were handled.',
  person_id LONG COMMENT 'The PERSON_ID of the PERSON for whom the condition is recorded.',
  condition_concept_id LONG COMMENT 'The CONDITION_CONCEPT_ID field is recommended for primary use in analyses, and must be used for network studies. This is the standard concept mapped from the source value which represents a condition',
  condition_start_date DATE COMMENT 'Use this date to determine the start date of the condition',
  condition_start_datetime TIMESTAMP,
  condition_end_date DATE COMMENT 'Use this date to determine the end date of the condition',
  condition_end_datetime TIMESTAMP,
  condition_type_concept_id LONG COMMENT 'This field can be used to determine the provenance of the Condition record, as in whether the condition was from an EHR system, insurance claim, registry, or other sources.',
  condition_status_concept_id LONG COMMENT 'This concept represents the point during the visit the diagnosis was given (admitting diagnosis, final diagnosis), whether the diagnosis was determined due to laboratory findings, if the diagnosis was exclusionary, or if it was a preliminary diagnosis, among others.',
  stop_reason STRING COMMENT 'The Stop Reason indicates why a Condition is no longer valid with respect to the purpose within the source data. Note that a Stop Reason does not necessarily imply that the condition is no longer occurring.',
  provider_id LONG COMMENT 'The provider associated with condition record, e.g. the provider who made the diagnosis or the provider who recorded the symptom.',
  visit_occurrence_id LONG COMMENT 'The visit during which the condition occurred.',
  visit_detail_id LONG COMMENT 'The VISIT_DETAIL record during which the condition occurred. For example, if the person was in the ICU at the time of the diagnosis the VISIT_OCCURRENCE record would reflect the overall hospital stay and the VISIT_DETAIL record would reflect the ICU stay during the hospital visit.',
  condition_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the condition that occurred. For example, this could be an ICD10 or Read code.',
  condition_source_concept_id LONG COMMENT 'This is the concept representing the condition source value and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Condition necessary for a given analytic use case. Consider using CONDITION_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network.',
  condition_status_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the condition status.'
) USING DELTA
COMMENT 'This table contains records of Events of a Person suggesting the presence of a disease or medical condition stated as a diagnosis, a sign, or a symptom, which is either observed by a Provider or reported by the patient.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DRUG_EXPOSURE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_exposure)

-- COMMAND ----------

CREATE OR REPLACE TABLE DRUG_EXPOSURE (
  drug_exposure_id LONG COMMENT 'The unique key given to records of drug dispensings or administrations for a person. Refer to the ETL for how duplicate drugs during the same visit were handled.',
  person_id LONG COMMENT 'The PERSON_ID of the PERSON for whom the drug dispensing or administration is recorded. This may be a system generated code.',
  drug_concept_id LONG COMMENT 'The DRUG_CONCEPT_ID field is recommended for primary use in analyses, and must be used for network studies. This is the standard concept mapped from the source concept id which represents a drug product or molecule otherwise introduced to the body. The drug concepts can have a varying degree of information about drug strength and dose. This information is relevant in the context of quantity and administration information in the subsequent fields plus strength information from the DRUG_STRENGTH table, provided as part of the standard vocabulary download.',
  drug_exposure_start_date DATE COMMENT 'Use this date to determine the start date of the drug record.',
  drug_exposure_start_datetime TIMESTAMP,
  drug_exposure_end_date DATE COMMENT 'The DRUG_EXPOSURE_END_DATE denotes the day the drug exposure ended for the patient.',
  drug_exposure_end_datetime TIMESTAMP,
  verbatim_end_date DATE COMMENT 'This is the end date of the drug exposure as it appears in the source data, if it is given',
  drug_type_concept_id LONG COMMENT 'You can use the TYPE_CONCEPT_ID to delineate between prescriptions written vs. prescriptions dispensed vs. medication history vs. patient-reported exposure, etc.',
  stop_reason STRING COMMENT 'The reason a person stopped a medication as it is represented in the source. Reasons include regimen completed, changed, removed, etc. This field will be retired in v6.0.',
  refills LONG COMMENT 'This is only filled in when the record is coming from a prescription written this field is meant to represent intended refills at time of the prescription.',
  quantity DOUBLE,
  days_supply LONG,
  sig STRING COMMENT 'This is the verbatim instruction for the drug as written by the provider.',
  route_concept_id LONG,
  lot_number STRING COMMENT 'An identifier assigned to a particular quantity or lot of drug product from the manufacturer.',
  provider_id LONG COMMENT 'The Provider associated with drug record, e.g. the provider who wrote the prescription or the provider who administered the drug.',
  visit_occurrence_id LONG COMMENT 'The Visit during which the drug was prescribed, administered or dispensed.',
  visit_detail_id LONG COMMENT 'The VISIT_DETAIL record during which the drug exposure occurred. For example, if the person was in the ICU at the time of the drug administration the VISIT_OCCURRENCE record would reflect the overall hospital stay and the VISIT_DETAIL record would reflect the ICU stay during the hospital visit.',
  drug_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the drug exposure that occurred. For example, this could be an NDC or Gemscript code.',
  drug_source_concept_id LONG COMMENT 'This is the concept representing the drug source value and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Drug necessary for a given analytic use case. Consider using DRUG_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network.',
  route_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the drug route.',
  dose_unit_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the dose unit of the drug given.'
) USING DELTA
COMMENT 'This table captures records about the exposure to a Drug ingested or otherwise introduced into the body. A Drug is a biochemical substance formulated in such a way that when administered to a Person it will exert a certain biochemical effect on the metabolism. Drugs include prescription and over-the-counter medicines, vaccines, and large-molecule biologic therapies. Radiological devices ingested or applied locally do not count as Drugs.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### PROCEDURE_OCCURRENCE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#procedure_occurrence)

-- COMMAND ----------

CREATE OR REPLACE TABLE PROCEDURE_OCCURRENCE (
  procedure_occurrence_id LONG COMMENT 'The unique key given to a procedure record for a person. Refer to the ETL for how duplicate procedures during the same visit were handled.',
  person_id LONG COMMENT 'The PERSON_ID of the PERSON for whom the procedure is recorded. This may be a system generated code.',
  procedure_concept_id LONG COMMENT 'The PROCEDURE_CONCEPT_ID field is recommended for primary use in analyses, and must be used for network studies. This is the standard concept mapped from the source value which represents a procedure',
  procedure_date DATE COMMENT 'Use this date to determine the date the procedure started.',
  procedure_datetime TIMESTAMP,
  procedure_end_date DATE COMMENT 'Use this field to house the date that the procedure ended.',
  procedure_end_datetime TIMESTAMP COMMENT 'Use this field to house the datetime that the procedure ended.',
  procedure_type_concept_id LONG COMMENT 'This field can be used to determine the provenance of the Procedure record, as in whether the procedure was from an EHR system, insurance claim, registry, or other sources.',
  modifier_concept_id LONG COMMENT 'The modifiers are intended to give additional information about the procedure but as of now the vocabulary is under review.',
  quantity LONG COMMENT 'If the quantity value is omitted, a single procedure is assumed.',
  provider_id LONG COMMENT 'The provider associated with the procedure record, e.g. the provider who performed the Procedure.',
  visit_occurrence_id LONG COMMENT 'The visit during which the procedure occurred.',
  visit_detail_id LONG COMMENT 'The VISIT_DETAIL record during which the Procedure occurred. For example, if the Person was in the ICU at the time of the Procedure the VISIT_OCCURRENCE record would reflect the overall hospital stay and the VISIT_DETAIL record would reflect the ICU stay during the hospital visit.',
  procedure_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the procedure that occurred. For example, this could be an CPT4 or OPCS4 code.',
  procedure_source_concept_id LONG COMMENT 'This is the concept representing the procedure source value and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Procedure necessary for a given analytic use case. Consider using PROCEDURE_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network.',
  modifier_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the modifier code for the procedure that occurred.'
) USING DELTA
COMMENT 'This table contains records of activities or processes ordered by, or carried out by, a healthcare provider on the patient with a diagnostic or therapeutic purpose.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DEVICE_EXPOSURE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#device_exposure)

-- COMMAND ----------

CREATE OR REPLACE TABLE DEVICE_EXPOSURE (
  device_exposure_id LONG COMMENT 'The unique key given to records a person\'s exposure to a foreign physical object or instrument.',
  person_id LONG,
  device_concept_id LONG COMMENT 'The DEVICE_CONCEPT_ID field is recommended for primary use in analyses, and must be used for network studies. This is the standard concept mapped from the source concept id which represents a foreign object or instrument the person was exposed to.',
  device_exposure_start_date DATE COMMENT 'Use this date to determine the start date of the device record.',
  device_exposure_start_datetime TIMESTAMP,
  device_exposure_end_date DATE COMMENT 'The DEVICE_EXPOSURE_END_DATE denotes the day the device exposure ended for the patient, if given.',
  device_exposure_end_datetime TIMESTAMP,
  device_type_concept_id LONG COMMENT 'You can use the TYPE_CONCEPT_ID to denote the provenance of the record, as in whether the record is from administrative claims or EHR.',
  unique_device_id STRING COMMENT 'This is the Unique Device Identification (UDI-DI) number for devices regulated by the FDA, if given.',
  production_id STRING COMMENT 'This is the Production Identifier (UDI-PI) portion of the Unique Device Identification.',
  quantity LONG,
  provider_id LONG COMMENT 'The Provider associated with device record, e.g. the provider who wrote the prescription or the provider who implanted the device.',
  visit_occurrence_id LONG COMMENT 'The Visit during which the device was prescribed or given.',
  visit_detail_id LONG COMMENT 'The Visit Detail during which the device was prescribed or given.',
  device_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the device exposure that occurred. For example, this could be an NDC or Gemscript code.',
  device_source_concept_id LONG COMMENT 'This is the concept representing the device source value and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Device necessary for a given analytic use case. Consider using DEVICE_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network.',
  unit_concept_id LONG COMMENT 'UNIT_SOURCE_VALUES should be mapped to a Standard Concept in the Unit domain that best represents the unit as given in the source data.',
  unit_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the unit of the Device. For example, blood transfusions are considered devices and can be given in mL quantities.',
  unit_source_concept_id LONG COMMENT 'This is the concept representing the UNIT_SOURCE_VALUE and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Unit necessary for a given analytic use case. Consider using UNIT_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network.'
) USING DELTA
COMMENT 'The Device domain captures information about a person\'s exposure to a foreign physical object or instrument which is used for diagnostic or therapeutic purposes through a mechanism beyond chemical action. Devices include implantable objects (e.g. pacemakers, stents, artificial joints), medical equipment and supplies (e.g. bandages, crutches, syringes), other instruments used in medical procedures (e.g. sutures, defibrillators) and material used in clinical care (e.g. adhesives, body material, dental material, surgical material).';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### MEASUREMENT
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#measurement)

-- COMMAND ----------

CREATE OR REPLACE TABLE MEASUREMENT (
  measurement_id LONG COMMENT 'The unique key given to a Measurement record for a Person. Refer to the ETL for how duplicate Measurements during the same Visit were handled.',
  person_id LONG COMMENT 'The PERSON_ID of the Person for whom the Measurement is recorded. This may be a system generated code.',
  measurement_concept_id LONG COMMENT 'The MEASUREMENT_CONCEPT_ID field is recommended for primary use in analyses, and must be used for network studies. This is the standard concept mapped from the source value which represents a measurement.',
  measurement_date DATE COMMENT 'Use this date to determine the date of the measurement.',
  measurement_datetime TIMESTAMP,
  measurement_time STRING,
  measurement_type_concept_id LONG COMMENT 'This field can be used to determine the provenance of the Measurement record, as in whether the measurement was from an EHR system, insurance claim, registry, or other sources.',
  operator_concept_id LONG COMMENT 'The meaning of Concept [4172703](https://athena.ohdsi.org/search-terms/terms/4172703) for \'=\' is identical to omission of a OPERATOR_CONCEPT_ID value. Since the use of this field is rare, it\'s important when devising analyses to not to forget testing for the content of this field for values different from =.',
  value_as_number DOUBLE COMMENT 'This is the numerical value of the Result of the Measurement, if available. Note that measurements such as blood pressures will be split into their component parts i.e. one record for systolic, one record for diastolic.',
  value_as_concept_id LONG COMMENT 'If the raw data gives a categorial result for measurements those values are captured and mapped to standard concepts. This can be done manually or using the "Maps to value" relationship in the vocabulary.',
  unit_concept_id LONG COMMENT 'At present, there isn\'t a prescribed unit for individual measurements, such as Hemoglobin A1C, meaning it\'s not obligatory to express these measurements as a percentage. UNIT_SOURCE_VALUES should be linked to a Standard Concept within the Unit domain that most accurately reflects the unit provided in the source data.',
  range_low DOUBLE COMMENT 'Ranges have the same unit as the VALUE_AS_NUMBER. These ranges are provided by the source and should remain NULL if not given.',
  range_high DOUBLE COMMENT 'Ranges have the same unit as the VALUE_AS_NUMBER. These ranges are provided by the source and should remain NULL if not given.',
  provider_id LONG COMMENT 'The provider associated with measurement record, e.g. the provider who ordered the test or the provider who recorded the result.',
  visit_occurrence_id LONG COMMENT 'The visit during which the Measurement occurred.',
  visit_detail_id LONG COMMENT 'The VISIT_DETAIL record during which the Measurement occurred. For example, if the Person was in the ICU at the time the VISIT_OCCURRENCE record would reflect the overall hospital stay and the VISIT_DETAIL record would reflect the ICU stay during the hospital visit.',
  measurement_source_value STRING COMMENT 'This field contains the exact value from the source data that represents the measurement that occurred.',
  measurement_source_concept_id LONG COMMENT 'This is the concept representing the MEASUREMENT_SOURCE_VALUE and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Measurement necessary for a given analytic use case. Consider using MEASUREMENT_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network.',
  unit_source_value STRING COMMENT 'This field contains the exact value from the source data that represents the unit of measurement used.',
  unit_source_concept_id LONG COMMENT '"This is the concept representing the UNIT_SOURCE_VALUE and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Measurement necessary for a given analytic use case. Consider using UNIT_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network."',
  value_source_value STRING COMMENT 'This field houses the verbatim result value of the Measurement from the source data .',
  measurement_event_id LONG COMMENT 'If the Measurement record is related to another record in the database, this field is the primary key of the linked record.',
  meas_event_field_concept_id LONG COMMENT 'If the Measurement record is related to another record in the database, this field is the CONCEPT_ID that identifies which table the primary key of the linked record came from.'
) USING DELTA
COMMENT 'The MEASUREMENT table contains records of Measurements, i.e. structured values (numerical or categorical) obtained through systematic and standardized examination or testing of a Person or Person\'s sample. The MEASUREMENT table contains both orders and results of such Measurements as laboratory tests, vital signs, quantitative findings from pathology reports, etc. Measurements are stored as attribute value pairs, with the attribute as the Measurement Concept and the value representing the result. The value can be a Concept (stored in VALUE_AS_CONCEPT), or a numerical value (VALUE_AS_NUMBER) with a Unit (UNIT_CONCEPT_ID). The Procedure for obtaining the sample is housed in the PROCEDURE_OCCURRENCE table, though it is unnecessary to create a PROCEDURE_OCCURRENCE record for each measurement if one does not exist in the source data. Measurements differ from Observations in that they require a standardized test or some other activity to generate a quantitative or qualitative result. If t...';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### OBSERVATION
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#observation)

-- COMMAND ----------

CREATE OR REPLACE TABLE OBSERVATION (
  observation_id LONG COMMENT 'The unique key given to an Observation record for a Person. Refer to the ETL for how duplicate Observations during the same Visit were handled.',
  person_id LONG COMMENT 'The PERSON_ID of the Person for whom the Observation is recorded. This may be a system generated code.',
  observation_concept_id LONG COMMENT 'The OBSERVATION_CONCEPT_ID field is recommended for primary use in analyses, and must be used for network studies.',
  observation_date DATE COMMENT 'The date of when the Observation was obtained. Depending on what the Observation represents this could be the date of a lab test, the date of a survey, or the date a patient\'s family history was taken.',
  observation_datetime TIMESTAMP,
  observation_type_concept_id LONG COMMENT 'This field can be used to determine the provenance of the Observation record, as in whether the measurement was from an EHR system, insurance claim, registry, or other sources.',
  value_as_number DOUBLE COMMENT 'This is the numerical value of the Result of the Observation, if applicable and available. It is not expected that all Observations will have numeric results, rather, this field is here to house values should they exist.',
  value_as_string STRING COMMENT 'This is the categorical value of the Result of the Observation, if applicable and available.',
  value_as_concept_id LONG COMMENT 'It is possible that some records destined for the Observation table have two clinical ideas represented in one source code. This is common with ICD10 codes that describe a family history of some Condition, for example. In OMOP the Vocabulary breaks these two clinical ideas into two codes; one becomes the OBSERVATION_CONCEPT_ID and the other becomes the VALUE_AS_CONCEPT_ID. It is important when using the Observation table to keep this possibility in mind and to examine the VALUE_AS_CONCEPT_ID field for relevant information.',
  qualifier_concept_id LONG COMMENT 'This field contains all attributes specifying the clinical fact further, such as as degrees, severities, drug-drug interaction alerts etc.',
  unit_concept_id LONG COMMENT 'There is currently no recommended unit for individual observation concepts. UNIT_SOURCE_VALUES should be mapped to a Standard Concept in the Unit domain that best represents the unit as given in the source data.',
  provider_id LONG COMMENT 'The provider associated with the observation record, e.g. the provider who ordered the test or the provider who recorded the result.',
  visit_occurrence_id LONG COMMENT 'The visit during which the Observation occurred.',
  visit_detail_id LONG COMMENT 'The VISIT_DETAIL record during which the Observation occurred. For example, if the Person was in the ICU at the time the VISIT_OCCURRENCE record would reflect the overall hospital stay and the VISIT_DETAIL record would reflect the ICU stay during the hospital visit.',
  observation_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the Observation that occurred. For example, this could be an ICD10 or Read code.',
  observation_source_concept_id LONG COMMENT 'This is the concept representing the OBSERVATION_SOURCE_VALUE and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Observation necessary for a given analytic use case. Consider using OBSERVATION_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network.',
  unit_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the unit of the Observation that occurred.',
  qualifier_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the qualifier of the Observation that occurred.',
  value_source_value STRING COMMENT 'This field houses the verbatim result value of the Observation from the source data. Do not get confused with the Observation_source_value which captures source value of the observation mapped to observation_concept_id. This field is the observation result value from the source.',
  observation_event_id LONG COMMENT 'If the Observation record is related to another record in the database, this field is the primary key of the linked record.',
  obs_event_field_concept_id LONG COMMENT 'If the Observation record is related to another record in the database, this field is the CONCEPT_ID that identifies which table the primary key of the linked record came from.'
) USING DELTA
COMMENT 'The OBSERVATION table captures clinical facts about a Person obtained in the context of examination, questioning or a procedure. Any data that cannot be represented by any other domains, such as social and lifestyle facts, medical history, family history, etc. are recorded here.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DEATH
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#death)

-- COMMAND ----------

CREATE OR REPLACE TABLE DEATH (
  person_id LONG,
  death_date DATE COMMENT 'The date the person was deceased.',
  death_datetime TIMESTAMP,
  death_type_concept_id LONG COMMENT 'This is the provenance of the death record, i.e., where it came from. It is possible that an administrative claims database would source death information from a government file so do not assume the Death Type is the same as the Visit Type, etc.',
  cause_concept_id LONG COMMENT 'This is the Standard Concept representing the Person\'s cause of death, if available.',
  cause_source_value STRING,
  cause_source_concept_id LONG
) USING DELTA
COMMENT 'The death domain contains the clinical event for how and when a Person dies. A person can have up to one record if the source system contains evidence about the Death, such as: Condition in an administrative claim, status of enrollment into a health plan, or explicit record in EHR data.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### NOTE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#note)

-- COMMAND ----------

CREATE OR REPLACE TABLE NOTE (
  note_id LONG COMMENT 'A unique identifier for each note.',
  person_id LONG,
  note_date DATE COMMENT 'The date the note was recorded.',
  note_datetime TIMESTAMP,
  note_type_concept_id LONG COMMENT 'The provenance of the note. Most likely this will be EHR.',
  note_class_concept_id LONG COMMENT 'A Standard Concept Id representing the HL7 LOINC Document Type Vocabulary classification of the note.',
  note_title STRING COMMENT 'The title of the note.',
  note_text STRING COMMENT 'The content of the note.',
  encoding_concept_id LONG COMMENT 'This is the Concept representing the character encoding type.',
  language_concept_id LONG COMMENT 'The language of the note.',
  provider_id LONG COMMENT 'The Provider who wrote the note.',
  visit_occurrence_id LONG COMMENT 'The Visit during which the note was written.',
  visit_detail_id LONG COMMENT 'The Visit Detail during which the note was written.',
  note_source_value STRING,
  note_event_id LONG COMMENT 'If the Note record is related to another record in the database, this field is the primary key of the linked record.',
  note_event_field_concept_id LONG COMMENT 'If the Note record is related to another record in the database, this field is the CONCEPT_ID that identifies which table the primary key of the linked record came from.'
) USING DELTA
COMMENT 'The NOTE table captures unstructured information that was recorded by a provider about a patient in free text (in ASCII, or preferably in UTF8 format) notes on a given date. The type of note_text is CLOB or varchar(MAX) depending on RDBMS.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### NOTE_NLP
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#note_nlp)

-- COMMAND ----------

CREATE OR REPLACE TABLE NOTE_NLP (
  note_nlp_id LONG COMMENT 'A unique identifier for the NLP record.',
  note_id LONG COMMENT 'This is the NOTE_ID for the NOTE record the NLP record is associated to.',
  section_concept_id LONG,
  snippet STRING COMMENT 'A small window of text surrounding the term',
  offset STRING COMMENT 'Character offset of the extracted term in the input note',
  lexical_variant STRING COMMENT 'Raw text extracted from the NLP tool.',
  note_nlp_concept_id LONG,
  note_nlp_source_concept_id LONG,
  nlp_system STRING,
  nlp_date DATE COMMENT 'The date of the note processing.',
  nlp_datetime TIMESTAMP COMMENT 'The date and time of the note processing.',
  term_exists STRING,
  term_temporal STRING,
  term_modifiers STRING
) USING DELTA
COMMENT 'The NOTE_NLP table encodes all output of NLP on clinical notes. Each row represents a single extracted term from a note.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### SPECIMEN
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#specimen)

-- COMMAND ----------

CREATE OR REPLACE TABLE SPECIMEN (
  specimen_id LONG COMMENT 'Unique identifier for each specimen.',
  person_id LONG COMMENT 'The person from whom the specimen is collected.',
  specimen_concept_id LONG,
  specimen_type_concept_id LONG,
  specimen_date DATE COMMENT 'The date the specimen was collected.',
  specimen_datetime TIMESTAMP,
  quantity DOUBLE COMMENT 'The amount of specimen collected from the person.',
  unit_concept_id LONG COMMENT 'The unit for the quantity of the specimen.',
  anatomic_site_concept_id LONG COMMENT 'This is the site on the body where the specimen is from.',
  disease_status_concept_id LONG,
  specimen_source_id STRING COMMENT 'This is the identifier for the specimen from the source system.',
  specimen_source_value STRING,
  unit_source_value STRING,
  anatomic_site_source_value STRING,
  disease_status_source_value STRING
) USING DELTA
COMMENT 'The specimen domain contains the records identifying biological samples from a person.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### FACT_RELATIONSHIP
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#fact_relationship)

-- COMMAND ----------

CREATE OR REPLACE TABLE FACT_RELATIONSHIP (
  domain_concept_id_1 LONG,
  fact_id_1 LONG,
  domain_concept_id_2 LONG,
  fact_id_2 LONG,
  relationship_concept_id LONG
) USING DELTA
COMMENT 'The FACT_RELATIONSHIP table contains records about the relationships between facts stored as records in any table of the CDM. Relationships can be defined between facts from the same domain, or different domains. Examples of Fact Relationships include: [Person relationships](https://athena.ohdsi.org/search-terms/terms?domain=Relationship&standardConcept=Standard&page=2&pageSize=15&query=) (parent-child), care site relationships (hierarchical organizational structure of facilities within a health system), indication relationship (between drug exposures and associated conditions), usage relationships (of devices during the course of an associated procedure), or facts derived from one another (measurements derived from an associated specimen).';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Standardized health system

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### LOCATION
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#location)

-- COMMAND ----------

CREATE OR REPLACE TABLE LOCATION (
  location_id LONG COMMENT 'The unique key given to a unique Location.',
  address_1 STRING COMMENT 'This is the first line of the address.',
  address_2 STRING COMMENT 'This is the second line of the address',
  city STRING,
  state STRING,
  zip STRING,
  county STRING,
  location_source_value STRING,
  country_concept_id LONG COMMENT 'The Concept Id representing the country. Values should conform to the [Geography](https://athena.ohdsi.org/search-terms/terms?domain=Geography&standardConcept=Standard&vocabulary=OSM&vocabulary=SNOMED&conceptClass=2nd+level&conceptClass=Location&page=1&pageSize=500&query=) domain.',
  country_source_value STRING COMMENT 'The name of the country.',
  latitude DOUBLE,
  longitude DOUBLE
) USING DELTA
COMMENT 'The LOCATION table represents a generic way to capture physical location or address information of Persons and Care Sites.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CARE_SITE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#care_site)

-- COMMAND ----------

CREATE OR REPLACE TABLE CARE_SITE (
  care_site_id LONG,
  care_site_name STRING COMMENT 'The name of the care_site as it appears in the source data',
  place_of_service_concept_id LONG COMMENT 'This is a high-level way of characterizing a Care Site. Typically, however, Care Sites can provide care in multiple settings (inpatient, outpatient, etc.) and this granularity should be reflected in the visit.',
  location_id LONG COMMENT 'The location_id from the LOCATION table representing the physical location of the care_site.',
  care_site_source_value STRING COMMENT 'The identifier of the care_site as it appears in the source data. This could be an identifier separate from the name of the care_site.',
  place_of_service_source_value STRING
) USING DELTA
COMMENT 'The CARE_SITE table contains a list of uniquely identified institutional (physical or organizational) units where healthcare delivery is practiced (offices, wards, hospitals, clinics, etc.).';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### PROVIDER
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#provider)

-- COMMAND ----------

CREATE OR REPLACE TABLE PROVIDER (
  provider_id LONG COMMENT 'It is assumed that every provider with a different unique identifier is in fact a different person and should be treated independently.',
  provider_name STRING COMMENT 'This field contains information that describes a healthcare provider.',
  npi STRING COMMENT 'This is the National Provider Number issued to health care providers in the US by the Centers for Medicare and Medicaid Services (CMS).',
  dea STRING COMMENT 'This is the identifier issued by the DEA, a US federal agency, that allows a provider to write prescriptions for controlled substances.',
  specialty_concept_id LONG COMMENT 'This field either represents the most common specialty that occurs in the data or the most specific concept that represents all specialties listed, should the provider have more than one. This includes physician specialties such as internal medicine, emergency medicine, etc. and allied health professionals such as nurses, midwives, and pharmacists.',
  care_site_id LONG COMMENT 'This is the CARE_SITE_ID for the location that the provider primarily practices in.',
  year_of_birth LONG,
  gender_concept_id LONG COMMENT 'This field represents the recorded gender of the provider in the source data.',
  provider_source_value STRING COMMENT 'Use this field to link back to providers in the source data. This is typically used for error checking of ETL logic.',
  specialty_source_value STRING COMMENT 'This refers to the specific type of healthcare provider or field of expertise listed in the source data, encompassing physician specialties like internal medicine, emergency medicine, etc., as well as allied health professionals such as nurses, midwives, and pharmacists. It covers medical specialties like surgery, internal medicine, and radiology, while other services like prosthetics, acupuncture, and physical therapy fall under the domain of "Service."',
  specialty_source_concept_id LONG COMMENT 'This is often zero as many sites use proprietary codes to store physician speciality.',
  gender_source_value STRING COMMENT 'This is provider\'s gender as it appears in the source data.',
  gender_source_concept_id LONG COMMENT 'This is often zero as many sites use proprietary codes to store provider gender.'
) USING DELTA
COMMENT 'The PROVIDER table contains a list of uniquely identified healthcare providers; duplication is not allowed. These are individuals providing hands-on healthcare to patients, such as physicians, nurses, midwives, physical therapists etc.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Standardized health economics

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### PAYER_PLAN_PERIOD
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#payer_plan_period)

-- COMMAND ----------

CREATE OR REPLACE TABLE PAYER_PLAN_PERIOD (
  payer_plan_period_id LONG COMMENT 'A unique identifier for each unique combination of a Person, Payer, Plan, and Period of time.',
  person_id LONG COMMENT 'The Person covered by the Plan.',
  payer_plan_period_start_date DATE COMMENT 'Start date of Plan coverage.',
  payer_plan_period_end_date DATE COMMENT 'End date of Plan coverage.',
  payer_concept_id LONG COMMENT 'This field represents the organization who reimburses the provider which administers care to the Person.',
  payer_source_value STRING COMMENT 'This is the Payer as it appears in the source data.',
  payer_source_concept_id LONG,
  plan_concept_id LONG COMMENT 'This field represents the specific health benefit Plan the Person is enrolled in.',
  plan_source_value STRING COMMENT 'This is the health benefit Plan of the Person as it appears in the source data.',
  plan_source_concept_id LONG,
  sponsor_concept_id LONG COMMENT 'This field represents the sponsor of the Plan who finances the Plan. This includes self-insured, small group health plan and large group health plan.',
  sponsor_source_value STRING COMMENT 'The Plan sponsor as it appears in the source data.',
  sponsor_source_concept_id LONG,
  family_source_value STRING COMMENT 'The common identifier for all people (often a family) that covered by the same policy.',
  stop_reason_concept_id LONG COMMENT 'This field represents the reason the Person left the Plan, if known.',
  stop_reason_source_value STRING COMMENT 'The Plan stop reason as it appears in the source data.',
  stop_reason_source_concept_id LONG
) USING DELTA
COMMENT 'The PAYER_PLAN_PERIOD table captures details of the period of time that a Person is continuously enrolled under a specific health Plan benefit structure from a given Payer. Each Person receiving healthcare is typically covered by a health benefit plan, which pays for (fully or partially), or directly provides, the care. These benefit plans are provided by payers, such as health insurances or state or government agencies. In each plan the details of the health benefits are defined for the Person or her family, and the health benefit Plan might change over time typically with increasing utilization (reaching certain cost thresholds such as deductibles), plan availability and purchasing choices of the Person. The unique combinations of Payer organizations, health benefit Plans and time periods in which they are valid for a Person are recorded in this table.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### COST
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#cost)

-- COMMAND ----------

CREATE OR REPLACE TABLE COST (
  cost_id LONG,
  cost_event_id LONG,
  cost_domain_id STRING,
  cost_type_concept_id LONG COMMENT 'The concept referenced in this field defines the source of the cost information, and therefore the perspective. It could be from the perspective of the payer, or the perspective of the provider. Therefore, cost really means either cost or revenue, and the direction of funds (incoming and outgoing) as well as the modus of its calculation is defined by this field.',
  currency_concept_id LONG,
  total_charge DOUBLE,
  total_cost DOUBLE COMMENT 'The cost of the goods or services the provider provides is often not known directly, but derived from the hospital charges multiplied by an average cost-to-charge ratio. This data is currently available for NIS datasets, or any other HCUP datasets.',
  total_paid DOUBLE COMMENT 'This field is calculated using the following formula: paid_by_payer + paid_by_patient + paid_by_primary. In claims data, this field is considered the calculated field the payer expects the provider to get reimbursed for goods and services, based on the payer\'s contractual obligations.',
  paid_by_payer DOUBLE COMMENT 'In claims data, generally there is one field representing the total payment from the payer for the service/device/drug. However, this field could be a calculated field if the source data provides separate payment information for the ingredient cost and the dispensing fee in case of prescription benefits. If there is more than one Payer in the source data, several cost records indicate that fact. The Payer reporting this reimbursement should be indicated under the payer_plan_id field.',
  paid_by_patient DOUBLE COMMENT 'This field is most often used in claims data to report the contracted amount the patient is responsible for reimbursing the provider for the goods and services she received. This is a calculated field using the following formula: paid_patient_copay + paid_patient_coinsurance + paid_patient_deductible.',
  paid_patient_copay DOUBLE COMMENT 'The paid_patient_copay field is only used for reporting a patient\'s copay amount reported on an insurance claim. This field contributes to the paid_by_patient variable.',
  paid_patient_coinsurance DOUBLE COMMENT 'The paid_patient_coinsurance field is only used for reporting a patient\'s coinsurance amount reported on an insurance claim. This field contributes to the paid_by_patient variable.',
  paid_patient_deductible DOUBLE COMMENT 'The paid_patient_deductible field is only used for reporting a patient\'s deductible amount reported on an insurance claim. This field contributes to the paid_by_patient variable.',
  paid_by_primary DOUBLE COMMENT 'The paid_by_primary field is only used for reporting a patient\'s primary insurance payment amount reported on the secondary payer insurance claim. If the source data has actual primary insurance payments, then the primary insurance payment should have its own cost record with a payer_plan_id set to the applicable payer.',
  paid_ingredient_cost DOUBLE,
  paid_dispensing_fee DOUBLE,
  payer_plan_period_id LONG,
  amount_allowed DOUBLE COMMENT 'This information is generally available in claims data. This is similar to the total_paid amount in that it shows what the payer expects the provider to be reimbursed after the payer and patient pay. This differs from the total_paid amount in that it is not a calculated field, but a field available directly in claims data. The field is payer-specific and the payer should be indicated by the payer_plan_id field.',
  revenue_code_concept_id LONG COMMENT 'Revenue codes are a method to charge for a class of procedures and conditions in the U.S. hospital system.',
  revenue_code_source_value STRING COMMENT 'Revenue codes are a method to charge for a class of procedures and conditions in the U.S. hospital system.',
  drg_concept_id LONG COMMENT 'DRG is a system to classify hospital cases into one of approximately 500 groups for reimbursement purposes. They have been used in the United States since 1983.',
  drg_source_value STRING COMMENT 'Diagnosis Related Groups are US codes used to classify hospital cases into one of approximately 500 groups.'
) USING DELTA
COMMENT 'The COST table captures records containing the cost of any medical event recorded in one of the OMOP clinical event tables such as DRUG_EXPOSURE, PROCEDURE_OCCURRENCE, VISIT_OCCURRENCE, VISIT_DETAIL, DEVICE_OCCURRENCE, OBSERVATION or MEASUREMENT. Each record in the cost table account for the amount of money transacted for the clinical event. So, the COST table may be used to represent both receivables (charges) and payments (paid), each transaction type represented by its COST_CONCEPT_ID. The COST_TYPE_CONCEPT_ID field will use concepts in the Standardized Vocabularies to designate the source (provenance) of the cost data. A reference to the health plan information in the PAYER_PLAN_PERIOD table is stored in the record for information used for the adjudication system to determine the persons benefit for the clinical event.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Standardized derived elements

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONDITION_ERA
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_era)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONDITION_ERA (
  condition_era_id LONG,
  person_id LONG,
  condition_concept_id LONG COMMENT 'The Concept Id representing the Condition.',
  condition_era_start_date DATE COMMENT 'The start date for the Condition Era constructed from the individual instances of Condition Occurrences. It is the start date of the very first chronologically recorded instance of the condition with at least 31 days since any prior record of the same Condition.',
  condition_era_end_date DATE COMMENT 'The end date for the Condition Era constructed from the individual instances of Condition Occurrences. It is the end date of the final continuously recorded instance of the Condition.',
  condition_occurrence_count LONG COMMENT 'The number of individual Condition Occurrences used to construct the condition era.'
) USING DELTA
COMMENT 'A Condition Era is defined as a span of time when the Person is assumed to have a given condition. Similar to Drug Eras, Condition Eras are chronological periods of Condition Occurrence and every Condition Occurrence record should be part of a Condition Era. Combining individual Condition Occurrences into a single Condition Era serves two purposes: - It allows aggregation of chronic conditions that require frequent ongoing care, instead of treating each Condition Occurrence as an independent event. - It allows aggregation of multiple, closely timed doctor visits for the same Condition to avoid double-counting the Condition Occurrences. For example, consider a Person who visits her Primary Care Physician (PCP) and who is referred to a specialist. At a later time, the Person visits the specialist, who confirms the PCP\'s original diagnosis and provides the appropriate treatment to resolve the condition. These two independent doctor visits should be aggregated into one Condition Era.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DRUG_ERA
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_era)

-- COMMAND ----------

CREATE OR REPLACE TABLE DRUG_ERA (
  drug_era_id LONG,
  person_id LONG,
  drug_concept_id LONG COMMENT 'The drug_concept_id should conform to the concept class \'ingredient\' as the drug_era is an era of time where a person is exposed to a particular drug ingredient.',
  drug_era_start_date DATE,
  drug_era_end_date DATE,
  drug_exposure_count LONG COMMENT 'The count of grouped DRUG_EXPOSURE records that were included in the DRUG_ERA row',
  gap_days LONG
) USING DELTA
COMMENT 'A Drug Era is defined as a span of time when the Person is assumed to be exposed to a particular active ingredient. A Drug Era is not the same as a Drug Exposure: Exposures are individual records corresponding to the source when Drug was delivered to the Person, while successive periods of Drug Exposures are combined under certain rules to produce continuous Drug Eras. Every record in the DRUG_EXPOSURE table should be part of a drug era based on the dates of exposure.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DOSE_ERA
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#dose_era)

-- COMMAND ----------

CREATE OR REPLACE TABLE DOSE_ERA (
  dose_era_id LONG,
  person_id LONG,
  drug_concept_id LONG COMMENT 'The Concept Id representing the specific drug ingredient.',
  unit_concept_id LONG COMMENT 'The Concept Id representing the unit of the specific drug ingredient.',
  dose_value DOUBLE COMMENT 'The numeric value of the dosage of the drug_ingredient.',
  dose_era_start_date DATE COMMENT 'The date the Person started on the specific dosage, with at least 31 days since any prior exposure.',
  dose_era_end_date DATE
) USING DELTA
COMMENT 'A Dose Era is defined as a span of time when the Person is assumed to be exposed to a constant dose of a specific active ingredient.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### EPISODE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#episode)

-- COMMAND ----------

CREATE OR REPLACE TABLE EPISODE (
  episode_id LONG COMMENT 'A unique identifier for each Episode.',
  person_id LONG COMMENT 'The PERSON_ID of the PERSON for whom the episode is recorded.',
  episode_concept_id LONG COMMENT 'The EPISODE_CONCEPT_ID represents the kind abstraction related to the disease phase, outcome or treatment.',
  episode_start_date DATE COMMENT 'The date when the Episode begins.',
  episode_start_datetime TIMESTAMP COMMENT 'The date and time when the Episode begins.',
  episode_end_date DATE COMMENT 'The date when the instance of the Episode is considered to have ended.',
  episode_end_datetime TIMESTAMP COMMENT 'The date when the instance of the Episode is considered to have ended.',
  episode_parent_id LONG COMMENT 'Use this field to find the Episode that subsumes the given Episode record. This is used in the case that an Episode are nested into each other.',
  episode_number LONG COMMENT 'For sequences of episodes, this is used to indicate the order the episodes occurred. For example, lines of treatment could be indicated here.',
  episode_object_concept_id LONG COMMENT 'A Standard Concept representing the disease phase, outcome, or other abstraction of which the episode consists. For example, if the EPISODE_CONCEPT_ID is [treatment regimen](https://athena.ohdsi.org/search-terms/terms/32531) then the EPISODE_OBJECT_CONCEPT_ID should contain the chemotherapy regimen concept, like [Afatinib monotherapy](https://athena.ohdsi.org/search-terms/terms/35804392).',
  episode_type_concept_id LONG COMMENT 'This field can be used to determine the provenance of the Episode record, as in whether the episode was from an EHR system, insurance claim, registry, or other sources.',
  episode_source_value STRING COMMENT 'The source code for the Episode as it appears in the source data. This code is mapped to a Standard Condition Concept in the Standardized Vocabularies and the original code is stored here for reference.',
  episode_source_concept_id LONG COMMENT 'A foreign key to a Episode Concept that refers to the code used in the source.'
) USING DELTA
COMMENT 'The EPISODE table aggregates lower-level clinical events (VISIT_OCCURRENCE, DRUG_EXPOSURE, PROCEDURE_OCCURRENCE, DEVICE_EXPOSURE) into a higher-level abstraction representing clinically and analytically relevant disease phases,outcomes and treatments. The EPISODE_EVENT table connects qualifying clinical events (VISIT_OCCURRENCE, DRUG_EXPOSURE, PROCEDURE_OCCURRENCE, DEVICE_EXPOSURE) to the appropriate EPISODE entry. For example cancers including their development over time, their treatment, and final resolution.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### EPISODE_EVENT
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#episode_event)

-- COMMAND ----------

CREATE OR REPLACE TABLE EPISODE_EVENT (
  episode_id LONG COMMENT 'Use this field to link the EPISODE_EVENT record to its EPISODE.',
  event_id LONG COMMENT 'This field is the primary key of the linked record in the database. For example, if the Episode Event is a Condition Occurrence, then the CONDITION_OCCURRENCE_ID of the linked record goes in this field.',
  episode_event_field_concept_id LONG COMMENT 'This field is the CONCEPT_ID that identifies which table the primary key of the linked record came from.'
) USING DELTA
COMMENT 'The EPISODE_EVENT table connects qualifying clinical events (such as CONDITION_OCCURRENCE, DRUG_EXPOSURE, PROCEDURE_OCCURRENCE, MEASUREMENT) to the appropriate EPISODE entry. For example, linking the precise location of the metastasis (cancer modifier in MEASUREMENT) to the disease episode.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Cohort tables

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### COHORT
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#cohort)

-- COMMAND ----------

CREATE OR REPLACE TABLE COHORT (
  cohort_definition_id LONG,
  subject_id LONG,
  cohort_start_date DATE,
  cohort_end_date DATE
) USING DELTA
COMMENT 'The subject of a cohort can have multiple, discrete records in the cohort table per cohort_definition_id, subject_id, and non-overlapping time periods. The definition of the cohort is contained within the COHORT_DEFINITION table. It is listed as part of the RESULTS schema because it is a table that users of the database as well as tools such as ATLAS need to be able to write to. The CDM and Vocabulary tables are all read-only so it is suggested that the COHORT and COHORT_DEFINTION tables are kept in a separate schema to alleviate confusion.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### COHORT_DEFINITION
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#cohort_definition)

-- COMMAND ----------

CREATE OR REPLACE TABLE COHORT_DEFINITION (
  cohort_definition_id LONG COMMENT 'This is the identifier given to the cohort, usually by the ATLAS application',
  cohort_definition_name STRING COMMENT 'A short description of the cohort',
  cohort_definition_description STRING COMMENT 'A complete description of the cohort.',
  definition_type_concept_id LONG COMMENT 'Type defining what kind of Cohort Definition the record represents and how the syntax may be executed.',
  cohort_definition_syntax STRING COMMENT 'Syntax or code to operationalize the Cohort Definition.',
  subject_concept_id LONG COMMENT 'This field contains a Concept that represents the domain of the subjects that are members of the cohort (e.g., Person, Provider, Visit).',
  cohort_initiation_date DATE COMMENT 'A date to indicate when the Cohort was initiated in the COHORT table.'
) USING DELTA
COMMENT 'The COHORT_DEFINITION table contains records defining a Cohort derived from the data through the associated description and syntax and upon instantiation (execution of the algorithm) placed into the COHORT table. Cohorts are a set of subjects that satisfy a given combination of inclusion criteria for a duration of time. The COHORT_DEFINITION table provides a standardized structure for maintaining the rules governing the inclusion of a subject into a cohort, and can store operational programming code to instantiate the cohort within the OMOP Common Data Model.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Record the OMOP CDM version in METADATA

-- COMMAND ----------

-- Positional insert in CDM column order:
-- metadata_id, metadata_concept_id, metadata_type_concept_id, name, value_as_string,
-- value_as_concept_id, value_as_number, metadata_date, metadata_datetime
INSERT INTO METADATA
VALUES
  (
    1,
    0,
    0,
    'OHDSI OMOP CDM Version',
    '5.4',
    756265, -- concept 756265 = OMOP CDM Version 5.4
    NULL,
    CURRENT_DATE(),
    CURRENT_TIMESTAMP()
  );

-- COMMAND ----------

SELECT
  *
FROM
  METADATA;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2021].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source).  All included or referenced third party libraries are subject to the licenses set forth below.
-- MAGIC
-- MAGIC |Library Name|Library License|Library License URL|Library Source URL|
-- MAGIC | :-: | :-:| :-: | :-:|
-- MAGIC |Smolder |Apache-2.0 License| https://github.com/databrickslabs/smolder | https://github.com/databrickslabs/smolder/blob/master/LICENSE|
-- MAGIC |Synthea|Apache License 2.0|https://github.com/synthetichealth/synthea/blob/master/LICENSE| https://github.com/synthetichealth/synthea|
-- MAGIC | OHDSI/CommonDataModel| Apache License 2.0 | https://github.com/OHDSI/CommonDataModel/blob/main/DESCRIPTION | https://github.com/OHDSI/CommonDataModel |
-- MAGIC | OHDSI/ETL-Synthea| Apache License 2.0 | https://github.com/OHDSI/ETL-Synthea/blob/master/LICENSE | https://github.com/OHDSI/ETL-Synthea |
-- MAGIC |OHDSI/OMOP-Queries|||https://github.com/OHDSI/OMOP-Queries|
-- MAGIC |The Book of OHDSI | Creative Commons Zero v1.0 Universal license.|https://ohdsi.github.io/TheBookOfOhdsi/index.html#license|https://ohdsi.github.io/TheBookOfOhdsi/|
