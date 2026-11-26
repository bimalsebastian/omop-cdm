-- Databricks notebook source
-- MAGIC %md
-- MAGIC You may find this series of notebooks at https://github.com/databricks-industry-solutions/omop-cdm. For more information about this solution accelerator, visit https://www.databricks.com/blog/2021/07/19/unlocking-the-power-of-health-data-with-a-modern-data-lakehouse.html.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Oncology episodes: EPISODE and EPISODE_EVENT (new in CDM v5.4)
-- MAGIC CDM v5.4 adds `EPISODE` and `EPISODE_EVENT` so that cancer data can be analysed at the level that matters clinically: the disease and its treatment, not single codes. This notebook derives two kinds of episode from the Synthea data already in the CDM, following the conventions of the [OHDSI Oncology Working Group](https://github.com/OHDSI/OncologyWG) and the OHDSI [ETL-LambdaBuilder](https://ohdsi.github.io/ETL-LambdaBuilder/) episode guidance:
-- MAGIC
-- MAGIC | Episode | `episode_concept_id` | Built from | Linked events (`EPISODE_EVENT`) |
-- MAGIC |---|---|---|---|
-- MAGIC | Disease episode, one per person per cancer site | 32528 *Disease First Occurrence* | first diagnosis of breast, lung, colon or prostate cancer; `episode_object_concept_id` = the site concept | every matching `CONDITION_OCCURRENCE` (field concept 1147127) |
-- MAGIC | Treatment regimen | 32531 *Treatment Regimen* | antineoplastic ingredient eras in `DRUG_ERA` (ATC L01, plus the endocrine cancer therapies L02B and L02AE) from 30 days before diagnosis; eras that start within 30 days of the previous one form one cycle, and consecutive cycles of the same ingredients resumed within 90 days form one regimen | the underlying `DRUG_EXPOSURE` records (field concept 1147094) |
-- MAGIC
-- MAGIC - `episode_type_concept_id` = 32880 *Standard algorithm*.
-- MAGIC - Regimens are numbered in time order per disease episode (`episode_number`) and point to their disease episode (`episode_parent_id`).
-- MAGIC - `episode_source_value` holds the cancer site, or the regimen's ingredients in alphabetical order, as in OHDSI OncoRegimenFinder.
-- MAGIC - `episode_object_concept_id` for regimens is 0, because the HemOnc regimen vocabulary is not in the sample vocabulary. With HemOnc loaded, map the ingredient set to a HemOnc regimen concept.
-- MAGIC
-- MAGIC **Vocabulary note:** the sample vocabulary predates the Episode domain, so concepts 32528, 32531, 32880, 1147127 and 1147094 are not in its `CONCEPT` table. The data quality gate reports this as a warning. A current Athena download includes them.

-- COMMAND ----------

-- MAGIC %run ./_config

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql(f"USE CATALOG {fq(catalog)}")
-- MAGIC spark.sql(f"USE SCHEMA {fq(cdm_schema)}")
-- MAGIC print(f"Deriving oncology episodes in {catalog}.{cdm_schema}")

-- COMMAND ----------

-- DBTITLE 1,cancer sites and their diagnoses
CREATE OR REPLACE TEMPORARY VIEW cancer_site AS
SELECT * FROM VALUES
  (4112853L, 'Breast cancer'),
  (443388L,  'Lung cancer'),
  (4180790L, 'Colon cancer'),
  (4196262L, 'Prostate cancer (metastatic)')
AS t(site_concept_id, site_label);

CREATE OR REPLACE TEMPORARY VIEW cancer_conditions AS
SELECT DISTINCT
  co.person_id,
  co.condition_occurrence_id,
  co.condition_start_date,
  s.site_concept_id,
  s.site_label
FROM condition_occurrence co
JOIN concept_ancestor ca ON ca.descendant_concept_id = co.condition_concept_id
JOIN cancer_site s ON s.site_concept_id = ca.ancestor_concept_id;

SELECT site_label, count(DISTINCT person_id) AS persons, count(*) AS condition_records
FROM cancer_conditions GROUP BY site_label ORDER BY persons DESC;

-- COMMAND ----------

-- DBTITLE 1,antineoplastic ingredient eras assigned to a disease episode
CREATE OR REPLACE TEMPORARY VIEW disease_first_occurrence AS
SELECT
  person_id,
  site_concept_id,
  site_label,
  min(condition_start_date) AS first_diagnosis_date
FROM cancer_conditions
GROUP BY person_id, site_concept_id, site_label;

CREATE OR REPLACE TEMPORARY VIEW antineoplastic_ingredient AS
SELECT DISTINCT ca.descendant_concept_id AS ingredient_concept_id
FROM concept_ancestor ca
JOIN concept a ON a.concept_id = ca.ancestor_concept_id
-- L01 antineoplastic agents; L02B hormone antagonists (tamoxifen, aromatase inhibitors, fulvestrant, anti-androgens);
-- L02AE GnRH analogues (leuprolide). The rest of L02A (progestogens, estrogens) is excluded: in Synthea,
-- medroxyprogesterone is a contraceptive, not cancer therapy.
WHERE a.vocabulary_id = 'ATC' AND a.concept_code IN ('L01', 'L02B', 'L02AE');

-- each era is assigned to the most recent cancer diagnosed before it (30-day tolerance)
CREATE OR REPLACE TEMPORARY VIEW oncology_eras AS
SELECT
  de.person_id,
  d.site_concept_id,
  de.drug_concept_id AS ingredient_concept_id,
  lower(c.concept_name) AS ingredient,
  de.drug_era_start_date,
  de.drug_era_end_date
FROM drug_era de
JOIN antineoplastic_ingredient ai ON ai.ingredient_concept_id = de.drug_concept_id
JOIN concept c ON c.concept_id = de.drug_concept_id
JOIN disease_first_occurrence d
  ON d.person_id = de.person_id
 AND de.drug_era_start_date >= date_sub(d.first_diagnosis_date, 30)
QUALIFY row_number() OVER (
  PARTITION BY de.person_id, de.drug_concept_id, de.drug_era_start_date
  ORDER BY d.first_diagnosis_date DESC) = 1;

-- a new regimen starts when an era starts more than 30 days after the previous era
CREATE OR REPLACE TEMPORARY VIEW regimen_cycle AS
WITH flagged AS (
  SELECT *,
    CASE WHEN datediff(drug_era_start_date,
                       lag(drug_era_start_date) OVER (PARTITION BY person_id, site_concept_id ORDER BY drug_era_start_date, ingredient)) <= 30
         THEN 0 ELSE 1 END AS new_regimen
  FROM oncology_eras
), numbered AS (
  SELECT *, sum(new_regimen) OVER (PARTITION BY person_id, site_concept_id ORDER BY drug_era_start_date, ingredient
                                   ROWS UNBOUNDED PRECEDING) AS regimen_number
  FROM flagged
)
SELECT
  person_id,
  site_concept_id,
  regimen_number,
  min(drug_era_start_date) AS regimen_start_date,
  max(drug_era_end_date) AS regimen_end_date,
  array_join(array_sort(collect_set(ingredient)), ', ') AS regimen_ingredients,
  collect_set(ingredient_concept_id) AS ingredient_ids
FROM numbered
GROUP BY person_id, site_concept_id, regimen_number;

-- consecutive cycles of the same regimen are merged (as in OHDSI OncoRegimenFinder) when the same ingredient
-- set resumes within 90 days; regimens are then renumbered, so episode_number behaves like a line of therapy
CREATE OR REPLACE TEMPORARY VIEW regimen AS
WITH flagged AS (
  SELECT *,
    CASE WHEN regimen_ingredients = lag(regimen_ingredients) OVER w
          AND datediff(regimen_start_date, lag(regimen_end_date) OVER w) <= 90
         THEN 0 ELSE 1 END AS new_line
  FROM regimen_cycle
  WINDOW w AS (PARTITION BY person_id, site_concept_id ORDER BY regimen_number)
), lines AS (
  SELECT *, sum(new_line) OVER (PARTITION BY person_id, site_concept_id ORDER BY regimen_number ROWS UNBOUNDED PRECEDING) AS line_number
  FROM flagged
)
SELECT
  person_id,
  site_concept_id,
  line_number AS regimen_number,
  min(regimen_start_date) AS regimen_start_date,
  max(regimen_end_date) AS regimen_end_date,
  first(regimen_ingredients) AS regimen_ingredients,
  array_distinct(flatten(collect_list(ingredient_ids))) AS ingredient_ids,
  count(*) AS cycles
FROM lines
GROUP BY person_id, site_concept_id, line_number;

SELECT regimen_ingredients, count(*) AS regimens, count(DISTINCT person_id) AS persons
FROM regimen GROUP BY regimen_ingredients ORDER BY regimens DESC LIMIT 20;

-- COMMAND ----------

-- DBTITLE 1,EPISODE
-- Disease episodes get ids 1..n; regimen ids follow. Positional insert in CDM v5.4 column order, every value named.
INSERT OVERWRITE episode
SELECT
  episode_id,
  person_id,
  episode_concept_id,
  episode_start_date,
  episode_start_datetime,
  episode_end_date,
  episode_end_datetime,
  episode_parent_id,
  episode_number,
  episode_object_concept_id,
  episode_type_concept_id,
  episode_source_value,
  episode_source_concept_id
FROM (
  SELECT
    row_number() OVER (ORDER BY person_id, site_concept_id) AS episode_id,
    person_id,
    32528 AS episode_concept_id,            -- Disease First Occurrence
    first_diagnosis_date AS episode_start_date,
    CAST(NULL AS TIMESTAMP) AS episode_start_datetime,
    CAST(NULL AS DATE) AS episode_end_date,
    CAST(NULL AS TIMESTAMP) AS episode_end_datetime,
    CAST(NULL AS BIGINT) AS episode_parent_id,
    1 AS episode_number,
    site_concept_id AS episode_object_concept_id,
    32880 AS episode_type_concept_id,       -- Standard algorithm
    site_label AS episode_source_value,
    0 AS episode_source_concept_id
  FROM disease_first_occurrence
  UNION ALL
  SELECT
    (SELECT count(*) FROM disease_first_occurrence)
      + row_number() OVER (ORDER BY r.person_id, r.site_concept_id, r.regimen_number) AS episode_id,
    r.person_id,
    32531 AS episode_concept_id,            -- Treatment Regimen
    r.regimen_start_date AS episode_start_date,
    CAST(NULL AS TIMESTAMP) AS episode_start_datetime,
    r.regimen_end_date AS episode_end_date,
    CAST(NULL AS TIMESTAMP) AS episode_end_datetime,
    d.disease_episode_id AS episode_parent_id,
    r.regimen_number AS episode_number,
    0 AS episode_object_concept_id,         -- HemOnc regimen concept when available
    32880 AS episode_type_concept_id,
    r.regimen_ingredients AS episode_source_value,
    0 AS episode_source_concept_id
  FROM regimen r
  JOIN (SELECT person_id, site_concept_id, row_number() OVER (ORDER BY person_id, site_concept_id) AS disease_episode_id
        FROM disease_first_occurrence) d
    ON d.person_id = r.person_id AND d.site_concept_id = r.site_concept_id
);

SELECT episode_concept_id, count(*) AS episodes, count(DISTINCT person_id) AS persons FROM episode GROUP BY episode_concept_id;

-- COMMAND ----------

-- DBTITLE 1,EPISODE_EVENT
INSERT OVERWRITE episode_event
SELECT
  episode_id,
  event_id,
  episode_event_field_concept_id
FROM (
  -- diagnoses that make up each disease episode
  SELECT DISTINCT
    e.episode_id,
    cc.condition_occurrence_id AS event_id,
    1147127 AS episode_event_field_concept_id   -- condition_occurrence.condition_occurrence_id
  FROM episode e
  JOIN cancer_conditions cc
    ON cc.person_id = e.person_id AND cc.site_concept_id = e.episode_object_concept_id
  WHERE e.episode_concept_id = 32528
  UNION ALL
  -- drug exposures that make up each treatment regimen
  SELECT DISTINCT
    e.episode_id,
    de.drug_exposure_id AS event_id,
    1147094 AS episode_event_field_concept_id   -- drug_exposure.drug_exposure_id
  FROM episode e
  JOIN episode d ON d.episode_id = e.episode_parent_id
  JOIN (SELECT person_id, site_concept_id, regimen_number, explode(ingredient_ids) AS ingredient_concept_id FROM regimen) ri
    ON ri.person_id = e.person_id AND ri.site_concept_id = d.episode_object_concept_id AND ri.regimen_number = e.episode_number
  JOIN concept_ancestor ca ON ca.ancestor_concept_id = ri.ingredient_concept_id
  JOIN drug_exposure de
    ON de.person_id = e.person_id
   AND de.drug_concept_id = ca.descendant_concept_id
   AND de.drug_exposure_start_date BETWEEN e.episode_start_date AND coalesce(e.episode_end_date, e.episode_start_date)
  WHERE e.episode_concept_id = 32531
);

SELECT episode_event_field_concept_id, count(*) AS links, count(DISTINCT episode_id) AS episodes FROM episode_event GROUP BY episode_event_field_concept_id;

-- COMMAND ----------

-- DBTITLE 1,example: first-line regimens by cancer site
SELECT
  d.episode_source_value AS cancer_site,
  r.episode_source_value AS first_regimen,
  count(DISTINCT r.person_id) AS patients
FROM episode r
JOIN episode d ON d.episode_id = r.episode_parent_id
WHERE r.episode_concept_id = 32531 AND r.episode_number = 1
GROUP BY ALL
ORDER BY cancer_site, patients DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2026].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source). Episode conventions adapted from the OHDSI Oncology Working Group and OHDSI ETL-LambdaBuilder (Apache License 2.0).
