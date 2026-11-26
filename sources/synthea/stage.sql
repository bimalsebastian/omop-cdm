-- Stage SQL for the Synthea CSV export (Synthea 3.x layout). Run by 20-omop54-load.
--
-- The loader exposes every bronze table of the source dictionary as a temporary view src_<table>
-- (for append feeds, only the latest delivery) and replaces {cdm}, {meta}, {stage} and {bronze}
-- with the fully qualified schema names. This file only says what each source record means in
-- OMOP terms; the loader assigns persistent ids, resolves concepts, routes each event to the CDM
-- table of its standard concept's domain and merges the result into the CDM. Contract: sources/README.md.
-- Conventions follow OHDSI ETL-Synthea (CDM v5.4), except that visits are one per encounter.

CREATE OR REPLACE TEMPORARY VIEW stage_person AS
SELECT
  Id AS person_source_key,
  CASE upper(GENDER) WHEN 'M' THEN 8507 WHEN 'F' THEN 8532 ELSE 0 END AS gender_concept_id,
  year(BIRTHDATE) AS year_of_birth,
  month(BIRTHDATE) AS month_of_birth,
  day(BIRTHDATE) AS day_of_birth,
  CAST(BIRTHDATE AS TIMESTAMP) AS birth_datetime,
  CASE lower(RACE)
    WHEN 'white' THEN 8527 WHEN 'black' THEN 8516 WHEN 'asian' THEN 8515
    WHEN 'native' THEN 8657 WHEN 'hawaiian' THEN 8557 ELSE 0 END AS race_concept_id,
  CASE lower(ETHNICITY) WHEN 'hispanic' THEN 38003563 WHEN 'nonhispanic' THEN 38003564 ELSE 0 END AS ethnicity_concept_id,
  Id AS person_source_value,
  GENDER AS gender_source_value,
  RACE AS race_source_value,
  ETHNICITY AS ethnicity_source_value
FROM src_patients
WHERE GENDER IS NOT NULL;

CREATE OR REPLACE TEMPORARY VIEW stage_death AS
SELECT
  Id AS person_source_key,
  DEATHDATE AS death_date,
  CAST(DEATHDATE AS TIMESTAMP) AS death_datetime,
  32817 AS death_type_concept_id          -- EHR
FROM src_patients
WHERE DEATHDATE IS NOT NULL;

-- One observation period per person: first encounter start to last encounter stop (OHDSI ETL-Synthea)
CREATE OR REPLACE TEMPORARY VIEW stage_observation_period AS
SELECT
  PATIENT AS person_source_key,
  CAST(min(START) AS DATE) AS observation_period_start_date,
  CAST(max(coalesce(STOP, START)) AS DATE) AS observation_period_end_date,
  32882 AS period_type_concept_id
FROM src_encounters
GROUP BY PATIENT;

CREATE OR REPLACE TEMPORARY VIEW stage_visit AS
SELECT
  Id AS visit_source_key,
  PATIENT AS person_source_key,
  CASE lower(ENCOUNTERCLASS)
    WHEN 'inpatient' THEN 9201
    WHEN 'emergency' THEN 9203 WHEN 'urgentcare' THEN 9203
    WHEN 'ambulatory' THEN 9202 WHEN 'wellness' THEN 9202 WHEN 'outpatient' THEN 9202
    ELSE 0 END AS visit_concept_id,
  CAST(START AS DATE) AS visit_start_date,
  START AS visit_start_datetime,
  CAST(coalesce(STOP, START) AS DATE) AS visit_end_date,
  coalesce(STOP, START) AS visit_end_datetime,
  32827 AS visit_type_concept_id,         -- EHR encounter record
  Id AS visit_source_value
FROM src_encounters;

-- Events: one view per source table, named stage_events_<name>. default_domain is used only when the
-- code has no standard concept; otherwise the standard concept's domain decides the CDM table.

CREATE OR REPLACE TEMPORARY VIEW stage_events_conditions AS
SELECT
  concat_ws('|', PATIENT, ENCOUNTER, CODE, CAST(START AS STRING)) AS event_source_key,
  PATIENT AS person_source_key,
  ENCOUNTER AS visit_source_key,
  'conditions' AS source_table,
  CODE AS source_code,
  'SNOMED' AS source_vocabulary_id,
  CODE AS source_value,
  DESCRIPTION AS source_description,
  'Condition' AS default_domain,
  START AS start_date,
  CAST(START AS TIMESTAMP) AS start_datetime,
  STOP AS end_date,
  CAST(STOP AS TIMESTAMP) AS end_datetime,
  32827 AS type_concept_id
FROM src_conditions;

CREATE OR REPLACE TEMPORARY VIEW stage_events_procedures AS
SELECT
  concat_ws('|', PATIENT, ENCOUNTER, CODE, CAST(START AS STRING)) AS event_source_key,
  PATIENT AS person_source_key,
  ENCOUNTER AS visit_source_key,
  'procedures' AS source_table,
  CODE AS source_code,
  'SNOMED' AS source_vocabulary_id,
  CODE AS source_value,
  DESCRIPTION AS source_description,
  'Procedure' AS default_domain,
  CAST(START AS DATE) AS start_date,
  START AS start_datetime,
  CAST(STOP AS DATE) AS end_date,
  STOP AS end_datetime,
  32827 AS type_concept_id
FROM src_procedures;

CREATE OR REPLACE TEMPORARY VIEW stage_events_medications AS
SELECT
  concat_ws('|', PATIENT, ENCOUNTER, CODE, CAST(START AS STRING)) AS event_source_key,
  PATIENT AS person_source_key,
  ENCOUNTER AS visit_source_key,
  'medications' AS source_table,
  CODE AS source_code,
  'RxNorm' AS source_vocabulary_id,
  CODE AS source_value,
  DESCRIPTION AS source_description,
  'Drug' AS default_domain,
  CAST(START AS DATE) AS start_date,
  START AS start_datetime,
  CAST(coalesce(STOP, START) AS DATE) AS end_date,
  coalesce(STOP, START) AS end_datetime,
  CAST(STOP AS DATE) AS verbatim_end_date,
  32838 AS type_concept_id,               -- EHR prescription
  CASE WHEN STOP IS NOT NULL THEN greatest(datediff(STOP, START), 1) END AS days_supply,
  CASE WHEN DISPENSES IS NOT NULL THEN greatest(DISPENSES - 1, 0) END AS refills
FROM src_medications;

CREATE OR REPLACE TEMPORARY VIEW stage_events_immunizations AS
SELECT
  concat_ws('|', PATIENT, ENCOUNTER, CODE, CAST(`DATE` AS STRING)) AS event_source_key,
  PATIENT AS person_source_key,
  ENCOUNTER AS visit_source_key,
  'immunizations' AS source_table,
  CODE AS source_code,
  'CVX' AS source_vocabulary_id,
  CODE AS source_value,
  DESCRIPTION AS source_description,
  'Drug' AS default_domain,
  CAST(`DATE` AS DATE) AS start_date,
  `DATE` AS start_datetime,
  CAST(`DATE` AS DATE) AS end_date,
  `DATE` AS end_datetime,
  32827 AS type_concept_id
FROM src_immunizations;

CREATE OR REPLACE TEMPORARY VIEW stage_events_observations AS
SELECT
  concat_ws('|', PATIENT, ENCOUNTER, CODE, CAST(`DATE` AS STRING), `VALUE`) AS event_source_key,
  PATIENT AS person_source_key,
  ENCOUNTER AS visit_source_key,
  'observations' AS source_table,
  CODE AS source_code,
  'LOINC' AS source_vocabulary_id,
  CODE AS source_value,
  DESCRIPTION AS source_description,
  'Measurement' AS default_domain,
  CAST(`DATE` AS DATE) AS start_date,
  `DATE` AS start_datetime,
  32827 AS type_concept_id,
  CASE WHEN lower(`TYPE`) = 'numeric' THEN try_cast(`VALUE` AS DOUBLE) END AS value_as_number,
  CASE WHEN lower(`TYPE`) <> 'numeric' THEN `VALUE` END AS value_as_string,
  `VALUE` AS value_source_value,
  UNITS AS unit_source_value
FROM src_observations;

CREATE OR REPLACE TEMPORARY VIEW stage_events_devices AS
SELECT
  concat_ws('|', PATIENT, ENCOUNTER, CODE, CAST(START AS STRING)) AS event_source_key,
  PATIENT AS person_source_key,
  ENCOUNTER AS visit_source_key,
  'devices' AS source_table,
  CODE AS source_code,
  'SNOMED' AS source_vocabulary_id,
  CODE AS source_value,
  DESCRIPTION AS source_description,
  'Device' AS default_domain,
  CAST(START AS DATE) AS start_date,
  START AS start_datetime,
  CAST(STOP AS DATE) AS end_date,
  STOP AS end_datetime,
  32827 AS type_concept_id,
  UDI AS unique_device_id
FROM src_devices;

CREATE OR REPLACE TEMPORARY VIEW stage_events_allergies AS
SELECT
  concat_ws('|', PATIENT, ENCOUNTER, CODE, CAST(START AS STRING)) AS event_source_key,
  PATIENT AS person_source_key,
  ENCOUNTER AS visit_source_key,
  'allergies' AS source_table,
  CODE AS source_code,
  'SNOMED' AS source_vocabulary_id,
  CODE AS source_value,
  DESCRIPTION AS source_description,
  'Observation' AS default_domain,
  START AS start_date,
  CAST(START AS TIMESTAMP) AS start_datetime,
  STOP AS end_date,
  CAST(STOP AS TIMESTAMP) AS end_datetime,
  32827 AS type_concept_id
FROM src_allergies;

CREATE OR REPLACE TEMPORARY VIEW stage_cdm_source AS
SELECT
  'Synthea synthetic health database' AS cdm_source_name,
  'Synthea' AS cdm_source_abbreviation,
  'Databricks HLS' AS cdm_holder,
  'SyntheaTM is a Synthetic Patient Population Simulator. The goal is to output synthetic, realistic (but not real), patient data and associated health records in a variety of formats.' AS source_description,
  'https://synthetichealth.github.io/synthea/' AS source_documentation_reference,
  'https://github.com/databricks-industry-solutions/omop-cdm' AS cdm_etl_reference,
  current_date() AS source_release_date;
