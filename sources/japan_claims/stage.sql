-- Stage SQL for the synthetic Japanese claims extract. Run by 20-omop54-load.
--
-- Bronze tables are exposed as src_<table> (members, receipts, diagnoses, drugs). Conventions follow
-- the public OHDSI JMDC ETL specification (https://ohdsi.github.io/ETL-LambdaBuilder/) where it applies.
-- Contract: sources/README.md.

CREATE OR REPLACE TEMPORARY VIEW stage_person AS
SELECT
  member_id AS person_source_key,
  CASE sex_code WHEN '1' THEN 8507 WHEN '2' THEN 8532 ELSE 0 END AS gender_concept_id,
  try_cast(substr(birth_year_month, 1, 4) AS INT) AS year_of_birth,
  try_cast(substr(birth_year_month, 5, 2) AS INT) AS month_of_birth,
  0 AS race_concept_id,                   -- not recorded in Japanese claims (OHDSI JMDC convention)
  0 AS ethnicity_concept_id,
  member_id AS person_source_value,
  sex_code AS gender_source_value
FROM src_members;

-- Enrolment: first day of 加入開始年月 to the last day of 加入終了年月
CREATE OR REPLACE TEMPORARY VIEW stage_observation_period AS
SELECT
  member_id AS person_source_key,
  try_to_date(concat(enrolment_start_ym, '01'), 'yyyyMMdd') AS observation_period_start_date,
  last_day(try_to_date(concat(enrolment_end_ym, '01'), 'yyyyMMdd')) AS observation_period_end_date,
  32813 AS period_type_concept_id         -- Claim enrolment record
FROM src_members;

-- One visit per monthly claim (レセプト), dated the 15th of 診療年月 (OHDSI JMDC convention)
CREATE OR REPLACE TEMPORARY VIEW jp_receipt AS
SELECT
  receipt_id,
  member_id,
  claim_type,
  days_of_care,
  try_to_date(concat(care_year_month, '15'), 'yyyyMMdd') AS visit_start_date
FROM src_receipts;

CREATE OR REPLACE TEMPORARY VIEW stage_visit AS
SELECT
  receipt_id AS visit_source_key,
  member_id AS person_source_key,
  CASE claim_type WHEN '入院' THEN 9201 ELSE 9202 END AS visit_concept_id,
  visit_start_date,
  date_add(visit_start_date, CASE WHEN claim_type = '入院' THEN greatest(coalesce(days_of_care, 1), 1) - 1 ELSE 0 END) AS visit_end_date,
  32810 AS visit_type_concept_id,         -- Claim
  claim_type AS visit_source_value
FROM jp_receipt;

-- Diagnoses: suspected (疑い) diagnoses are not conditions. Diagnoses without an ICD-10 code (for example
-- 肩こり) keep the claim disease-name code, so they reach the mapping worklist with their Japanese name.
CREATE OR REPLACE TEMPORARY VIEW stage_events_diagnoses AS
SELECT
  concat_ws('|', d.receipt_id, d.disease_code) AS event_source_key,
  d.member_id AS person_source_key,
  d.receipt_id AS visit_source_key,
  'diagnoses' AS source_table,
  coalesce(d.icd10_code, d.disease_code) AS source_code,
  CASE WHEN d.icd10_code IS NOT NULL THEN 'ICD10' ELSE 'JP_DISEASE_SYNTHETIC' END AS source_vocabulary_id,
  concat_ws(' | ', d.disease_code, d.disease_name_ja) AS source_value,
  d.disease_name_ja AS source_description,
  'Condition' AS default_domain,
  coalesce(d.care_start_date, r.visit_start_date) AS start_date,
  32810 AS type_concept_id,               -- Claim
  CASE WHEN d.main_diagnosis_flag = 1 THEN 32902 ELSE 32908 END AS condition_status_concept_id,  -- primary / secondary
  CAST(d.main_diagnosis_flag AS STRING) AS condition_status_source_value
FROM src_diagnoses d
LEFT JOIN jp_receipt r ON r.receipt_id = d.receipt_id
WHERE coalesce(d.suspected_flag, 0) <> 1;

-- Drugs: end date = start + min(投与日数, 180) - 1
CREATE OR REPLACE TEMPORARY VIEW stage_events_drugs AS
SELECT
  concat_ws('|', dr.receipt_id, dr.drug_code, CAST(dr.dispense_date AS STRING)) AS event_source_key,
  dr.member_id AS person_source_key,
  dr.receipt_id AS visit_source_key,
  'drugs' AS source_table,
  dr.drug_code AS source_code,
  'JP_DRUG_SYNTHETIC' AS source_vocabulary_id,
  concat_ws(' | ', dr.drug_code, dr.drug_name_ja) AS source_value,
  concat_ws(' / ', dr.drug_name_ja, dr.generic_name_ja) AS source_description,
  'Drug' AS default_domain,
  coalesce(dr.dispense_date, r.visit_start_date) AS start_date,
  date_add(coalesce(dr.dispense_date, r.visit_start_date), least(greatest(coalesce(dr.days_supplied, 1), 1), 180) - 1) AS end_date,
  CASE WHEN r.claim_type = '入院' THEN 32818 ELSE 32869 END AS type_concept_id,   -- EHR administration / pharmacy claim
  dr.quantity AS quantity,
  least(dr.days_supplied, 180) AS days_supply
FROM src_drugs dr
LEFT JOIN jp_receipt r ON r.receipt_id = dr.receipt_id;

-- Source-derived mappings for the vendor drug codes (not in Athena): drug code to the RxNorm / RxNorm
-- Extension ingredient below its ATC class. SME-approved mappings (meta_schema.approved_mappings) take
-- precedence over these; drugs without an ATC code (Kampo, some Japan-only drugs) go to the worklist.
CREATE OR REPLACE TEMPORARY VIEW atc_ingredient AS
SELECT atc_code, concept_id, vocabulary_id
FROM (
  SELECT
    a.concept_code AS atc_code,
    i.concept_id,
    i.vocabulary_id,
    row_number() OVER (PARTITION BY a.concept_code
                       ORDER BY ca.min_levels_of_separation, CASE i.vocabulary_id WHEN 'RxNorm' THEN 0 ELSE 1 END, i.concept_id) AS rn
  FROM {cdm}.concept a
  JOIN {cdm}.concept_ancestor ca ON ca.ancestor_concept_id = a.concept_id
  JOIN {cdm}.concept i ON i.concept_id = ca.descendant_concept_id
  WHERE a.vocabulary_id = 'ATC' AND i.concept_class_id = 'Ingredient' AND i.standard_concept = 'S'
)
WHERE rn = 1;

CREATE OR REPLACE TEMPORARY VIEW stage_source_to_concept_map AS
SELECT
  m.drug_code AS source_code,
  0 AS source_concept_id,
  'JP_DRUG_SYNTHETIC' AS source_vocabulary_id,
  concat_ws(' / ', m.drug_name_ja, m.generic_name_ja, m.atc_code) AS source_code_description,
  ai.concept_id AS target_concept_id,
  ai.vocabulary_id AS target_vocabulary_id,
  DATE'1970-01-01' AS valid_start_date,
  DATE'2099-12-31' AS valid_end_date,
  CAST(NULL AS STRING) AS invalid_reason
FROM (SELECT drug_code, max(drug_name_ja) AS drug_name_ja, max(generic_name_ja) AS generic_name_ja, max(atc_code) AS atc_code
      FROM src_drugs GROUP BY drug_code) m
JOIN atc_ingredient ai ON ai.atc_code = m.atc_code;

CREATE OR REPLACE TEMPORARY VIEW stage_cdm_source AS
SELECT
  'Synthetic Japanese claims (generated)' AS cdm_source_name,
  'JP-CLAIMS-SYN' AS cdm_source_abbreviation,
  'Databricks HLS' AS cdm_holder,
  'Synthetic Japanese health insurance claims (members, claims, diagnoses, drugs) generated by 12-japan-claims-generate, CP932-encoded with Japanese headers.' AS source_description,
  'https://ohdsi.github.io/ETL-LambdaBuilder/' AS source_documentation_reference,
  'https://github.com/databricks-industry-solutions/omop-cdm' AS cdm_etl_reference,
  current_date() AS source_release_date;
