-- Databricks notebook source
-- MAGIC %md
-- MAGIC # ETL: Japanese claims to OMOP CDM v5.4
-- MAGIC Maps the bronze Japanese claims tables (`13-japan-claims-ingest`) to the CDM, following the public OHDSI [JMDC ETL specification](https://ohdsi.github.io/ETL-LambdaBuilder/) where it applies:
-- MAGIC
-- MAGIC | CDM table | Rule |
-- MAGIC |---|---|
-- MAGIC | `PERSON` | sex 1/2 to 8507/8532; year and month of birth from 生年月; race and ethnicity 0 |
-- MAGIC | `OBSERVATION_PERIOD` | enrolment from the first day of 加入開始年月 to the last day of 加入終了年月; type 32813 (claim enrolment record) |
-- MAGIC | `VISIT_OCCURRENCE` | one visit per claim (レセプト); 入院 = 9201, 外来/調剤 = 9202; start on the 15th of 診療年月; type 32810 (Claim) |
-- MAGIC | `CONDITION_OCCURRENCE` | ICD-10 (WHO) codes mapped to standard Condition concepts; **suspected (疑い) diagnoses are not loaded**; 主傷病 = 32902 primary / 32908 secondary; `condition_source_value` = `code \| 日本語病名`; type 32810 |
-- MAGIC | `SOURCE_TO_CONCEPT_MAP` | local mappings for the vendor drug codes (not in Athena): drug code to the RxNorm / RxNorm Extension ingredient below its ATC class |
-- MAGIC | `DRUG_EXPOSURE` | drug code mapped through `SOURCE_TO_CONCEPT_MAP`; end date = start + min(投与日数, 180) - 1; type 32869 (pharmacy claim) or 32818 (inpatient administration) |
-- MAGIC
-- MAGIC Codes without a standard concept are kept with concept 0, so they are counted by the data quality gate and listed in the mapping worklist with their Japanese names.

-- COMMAND ----------

-- MAGIC %run ./_config

-- COMMAND ----------

-- MAGIC %python
-- MAGIC for t in ["members", "receipts", "diagnoses", "drugs"]:
-- MAGIC     spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW jp_{t} AS SELECT * FROM {fq(catalog, bronze_schema, t)}")
-- MAGIC spark.sql(f"USE CATALOG {fq(catalog)}")
-- MAGIC spark.sql(f"USE SCHEMA {fq(cdm_schema)}")
-- MAGIC print(f"Japanese claims {catalog}.{bronze_schema} -> OMOP CDM v{CDM_VERSION} {catalog}.{cdm_schema}")

-- COMMAND ----------

-- DBTITLE 1,surrogate keys
CREATE OR REPLACE TEMPORARY VIEW jp_person_key AS
SELECT member_id, row_number() OVER (ORDER BY member_id) AS person_id FROM (SELECT DISTINCT member_id FROM jp_members);

CREATE OR REPLACE TEMPORARY VIEW jp_visit_key AS
SELECT receipt_id, row_number() OVER (ORDER BY receipt_id) AS visit_occurrence_id FROM (SELECT DISTINCT receipt_id FROM jp_receipts);

-- COMMAND ----------

-- DBTITLE 1,person
INSERT OVERWRITE person
SELECT
  k.person_id AS person_id,
  CASE m.sex_code WHEN '1' THEN 8507 WHEN '2' THEN 8532 ELSE 0 END AS gender_concept_id,
  try_cast(substr(m.birth_year_month, 1, 4) AS INT) AS year_of_birth,
  try_cast(substr(m.birth_year_month, 5, 2) AS INT) AS month_of_birth,
  NULL AS day_of_birth,
  NULL AS birth_datetime,
  0 AS race_concept_id,
  0 AS ethnicity_concept_id,
  NULL AS location_id,
  NULL AS provider_id,
  NULL AS care_site_id,
  m.member_id AS person_source_value,
  m.sex_code AS gender_source_value,
  0 AS gender_source_concept_id,
  NULL AS race_source_value,
  0 AS race_source_concept_id,
  NULL AS ethnicity_source_value,
  0 AS ethnicity_source_concept_id
FROM jp_members m
JOIN jp_person_key k USING (member_id);

-- COMMAND ----------

-- DBTITLE 1,observation_period
INSERT OVERWRITE observation_period
SELECT
  row_number() OVER (ORDER BY k.person_id) AS observation_period_id,
  k.person_id AS person_id,
  try_to_date(concat(m.enrolment_start_ym, '01'), 'yyyyMMdd') AS observation_period_start_date,
  last_day(try_to_date(concat(m.enrolment_end_ym, '01'), 'yyyyMMdd')) AS observation_period_end_date,
  32813 AS period_type_concept_id           -- Claim enrolment record
FROM jp_members m
JOIN jp_person_key k USING (member_id);

-- COMMAND ----------

-- DBTITLE 1,visit_occurrence
INSERT OVERWRITE visit_occurrence
SELECT
  vk.visit_occurrence_id AS visit_occurrence_id,
  pk.person_id AS person_id,
  CASE r.claim_type WHEN '入院' THEN 9201 ELSE 9202 END AS visit_concept_id,
  make_date(try_cast(substr(r.care_year_month, 1, 4) AS INT), try_cast(substr(r.care_year_month, 5, 2) AS INT), 15) AS visit_start_date,
  NULL AS visit_start_datetime,
  date_add(make_date(try_cast(substr(r.care_year_month, 1, 4) AS INT), try_cast(substr(r.care_year_month, 5, 2) AS INT), 15),
           CASE WHEN r.claim_type = '入院' THEN greatest(coalesce(r.days_of_care, 1), 1) - 1 ELSE 0 END) AS visit_end_date,
  NULL AS visit_end_datetime,
  32810 AS visit_type_concept_id,           -- Claim
  NULL AS provider_id,
  NULL AS care_site_id,
  r.claim_type AS visit_source_value,
  0 AS visit_source_concept_id,
  0 AS admitted_from_concept_id,
  NULL AS admitted_from_source_value,
  0 AS discharged_to_concept_id,
  NULL AS discharged_to_source_value,
  NULL AS preceding_visit_occurrence_id
FROM jp_receipts r
JOIN jp_visit_key vk USING (receipt_id)
JOIN jp_person_key pk USING (member_id);

-- COMMAND ----------

-- DBTITLE 1,condition_occurrence
INSERT OVERWRITE condition_occurrence
SELECT
  row_number() OVER (ORDER BY pk.person_id, d.receipt_id, d.disease_code, stsvm.target_concept_id) AS condition_occurrence_id,
  pk.person_id AS person_id,
  coalesce(stsvm.target_concept_id, 0) AS condition_concept_id,
  coalesce(d.care_start_date, v.visit_start_date) AS condition_start_date,
  NULL AS condition_start_datetime,
  NULL AS condition_end_date,
  NULL AS condition_end_datetime,
  32810 AS condition_type_concept_id,                                              -- Claim
  CASE WHEN d.main_diagnosis_flag = 1 THEN 32902 ELSE 32908 END AS condition_status_concept_id,  -- primary / secondary
  NULL AS stop_reason,
  NULL AS provider_id,
  vk.visit_occurrence_id AS visit_occurrence_id,
  NULL AS visit_detail_id,
  concat_ws(' | ', d.disease_code, d.disease_name_ja) AS condition_source_value,
  coalesce(stsrc.source_concept_id, 0) AS condition_source_concept_id,
  CAST(d.main_diagnosis_flag AS STRING) AS condition_status_source_value
FROM jp_diagnoses d
JOIN jp_person_key pk USING (member_id)
JOIN jp_visit_key vk USING (receipt_id)
JOIN visit_occurrence v ON v.visit_occurrence_id = vk.visit_occurrence_id
LEFT JOIN source_to_standard_vocab_map stsvm
  ON stsvm.source_code = d.icd10_code
 AND stsvm.source_vocabulary_id = 'ICD10'
 AND stsvm.target_domain_id = 'Condition'
 AND stsvm.target_standard_concept = 'S'
 AND (stsvm.target_invalid_reason IS NULL OR stsvm.target_invalid_reason = '')
LEFT JOIN source_to_source_vocab_map stsrc
  ON stsrc.source_code = d.icd10_code AND stsrc.source_vocabulary_id = 'ICD10'
WHERE coalesce(d.suspected_flag, 0) <> 1;   -- 疑い (suspected) diagnoses are not conditions

-- COMMAND ----------

-- DBTITLE 1,source_to_concept_map: local mappings for the vendor drug codes
CREATE OR REPLACE TEMPORARY VIEW atc_ingredient AS
SELECT atc_code, concept_id, vocabulary_id
FROM (
  SELECT
    a.concept_code AS atc_code,
    i.concept_id,
    i.vocabulary_id,
    row_number() OVER (PARTITION BY a.concept_code
                       ORDER BY ca.min_levels_of_separation, CASE i.vocabulary_id WHEN 'RxNorm' THEN 0 ELSE 1 END, i.concept_id) AS rn
  FROM concept a
  JOIN concept_ancestor ca ON ca.ancestor_concept_id = a.concept_id
  JOIN concept i ON i.concept_id = ca.descendant_concept_id
  WHERE a.vocabulary_id = 'ATC' AND i.concept_class_id = 'Ingredient' AND i.standard_concept = 'S'
)
WHERE rn = 1;

INSERT OVERWRITE source_to_concept_map
SELECT
  source_code,
  source_concept_id,
  source_vocabulary_id,
  source_code_description,
  target_concept_id,
  target_vocabulary_id,
  valid_start_date,
  valid_end_date,
  invalid_reason
FROM (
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
        FROM jp_drugs GROUP BY drug_code) m
  JOIN atc_ingredient ai ON ai.atc_code = m.atc_code
);

SELECT s.source_code, s.source_code_description, c.concept_name AS target_ingredient, s.target_vocabulary_id
FROM source_to_concept_map s JOIN concept c ON c.concept_id = s.target_concept_id
ORDER BY s.source_code;

-- COMMAND ----------

-- DBTITLE 1,drug_exposure
INSERT OVERWRITE drug_exposure
SELECT
  row_number() OVER (ORDER BY pk.person_id, dr.receipt_id, dr.drug_code, dr.dispense_date) AS drug_exposure_id,
  pk.person_id AS person_id,
  coalesce(stcm.target_concept_id, 0) AS drug_concept_id,
  coalesce(dr.dispense_date, v.visit_start_date) AS drug_exposure_start_date,
  NULL AS drug_exposure_start_datetime,
  date_add(coalesce(dr.dispense_date, v.visit_start_date), least(greatest(coalesce(dr.days_supplied, 1), 1), 180) - 1) AS drug_exposure_end_date,
  NULL AS drug_exposure_end_datetime,
  NULL AS verbatim_end_date,
  CASE WHEN r.claim_type = '入院' THEN 32818 ELSE 32869 END AS drug_type_concept_id,   -- EHR administration / pharmacy claim
  NULL AS stop_reason,
  NULL AS refills,
  dr.quantity AS quantity,
  least(dr.days_supplied, 180) AS days_supply,
  NULL AS sig,
  0 AS route_concept_id,
  NULL AS lot_number,
  NULL AS provider_id,
  vk.visit_occurrence_id AS visit_occurrence_id,
  NULL AS visit_detail_id,
  concat_ws(' | ', dr.drug_code, dr.drug_name_ja) AS drug_source_value,
  0 AS drug_source_concept_id,
  NULL AS route_source_value,
  NULL AS dose_unit_source_value
FROM jp_drugs dr
JOIN jp_person_key pk USING (member_id)
JOIN jp_visit_key vk USING (receipt_id)
JOIN jp_receipts r USING (receipt_id)
JOIN visit_occurrence v ON v.visit_occurrence_id = vk.visit_occurrence_id
LEFT JOIN source_to_concept_map stcm
  ON stcm.source_code = dr.drug_code AND stcm.source_vocabulary_id = 'JP_DRUG_SYNTHETIC';

-- COMMAND ----------

-- DBTITLE 1,cdm_source
INSERT OVERWRITE cdm_source
SELECT
  'Synthetic Japanese claims (generated)' AS cdm_source_name,
  'JP-CLAIMS-SYN' AS cdm_source_abbreviation,
  'Databricks HLS' AS cdm_holder,
  'Synthetic Japanese health insurance claims (members, claims, diagnoses, drugs) generated by 12-japan-claims-generate, CP932-encoded with Japanese headers.' AS source_description,
  'https://ohdsi.github.io/ETL-LambdaBuilder/' AS source_documentation_reference,
  'https://github.com/databricks-industry-solutions/omop-cdm' AS cdm_etl_reference,
  current_date() AS source_release_date,
  current_date() AS cdm_release_date,
  '5.4' AS cdm_version,
  756265 AS cdm_version_concept_id,
  vocabulary_version
FROM vocabulary WHERE vocabulary_id = 'None';

-- COMMAND ----------

-- DBTITLE 1,summary
SELECT 'person' AS table_name, count(*) AS n_rows FROM person
UNION ALL SELECT 'visit_occurrence', count(*) FROM visit_occurrence
UNION ALL SELECT 'condition_occurrence', count(*) FROM condition_occurrence
UNION ALL SELECT 'condition_occurrence mapped', count_if(condition_concept_id <> 0) FROM condition_occurrence
UNION ALL SELECT 'drug_exposure', count(*) FROM drug_exposure
UNION ALL SELECT 'drug_exposure mapped', count_if(drug_concept_id <> 0) FROM drug_exposure;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2026].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source). Conventions adapted from the OHDSI JMDC ETL specification (Apache License 2.0).
