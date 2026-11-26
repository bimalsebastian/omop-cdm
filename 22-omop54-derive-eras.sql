-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Derive CONDITION_ERA and DRUG_ERA (OHDSI era logic), for the persons whose events changed
-- MAGIC Eras are derived from the CDM, not from the source, so this notebook serves every source. `20-omop54-load` writes the persons whose condition or drug events were inserted, updated or deleted to `stage_schema.affected_persons` (all persons on a rebuild, the change data feed on an incremental load). Their eras are deleted and derived again; everyone else's eras are left alone.
-- MAGIC
-- MAGIC | Era | Rule |
-- MAGIC |---|---|
-- MAGIC | `CONDITION_ERA` | condition occurrences of the same standard concept within a 30-day persistence window; unmapped records (concept 0) are not grouped into eras |
-- MAGIC | `DRUG_ERA` | drug exposures rolled up to RxNorm ingredients; overlapping exposures merged, then a 30-day persistence window; `gap_days` = era length minus days exposed |
-- MAGIC
-- MAGIC Era ids are a hash of person, concept and era start, so an unchanged era keeps its id. Logic adapted from the OHDSI era scripts used in ETL-Synthea (CDM v5.4 date columns).

-- COMMAND ----------

-- MAGIC %run ./_config

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql(f"USE CATALOG {fq(catalog)}")
-- MAGIC spark.sql(f"USE SCHEMA {fq(cdm_schema)}")
-- MAGIC affected = fq(catalog, stage_schema, "affected_persons")
-- MAGIC if spark.catalog.tableExists(f"{catalog}.{stage_schema}.affected_persons"):
-- MAGIC     spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW era_persons AS SELECT DISTINCT person_id FROM {affected}")
-- MAGIC else:
-- MAGIC     spark.sql("CREATE OR REPLACE TEMPORARY VIEW era_persons AS SELECT person_id FROM person")
-- MAGIC print(f"Deriving eras in {catalog}.{cdm_schema} for {spark.table('era_persons').count():,} persons")

-- COMMAND ----------

-- DBTITLE 1,CONDITION_ERA
CREATE OR REPLACE TEMPORARY VIEW cteConditionTarget AS
SELECT
  co.condition_occurrence_id,
  co.person_id,
  co.condition_concept_id,
  co.condition_start_date,
  coalesce(co.condition_end_date, date_add(co.condition_start_date, 1)) AS condition_end_date
FROM condition_occurrence co
JOIN era_persons ep ON ep.person_id = co.person_id
WHERE co.condition_concept_id <> 0;

CREATE OR REPLACE TEMPORARY VIEW cteConditionEndDates AS
SELECT person_id, condition_concept_id, date_add(event_date, -30) AS end_date      -- unpad the end date
FROM (
  SELECT
    person_id, condition_concept_id, event_date, event_type,
    max(start_ordinal) OVER (PARTITION BY person_id, condition_concept_id ORDER BY event_date, event_type ROWS UNBOUNDED PRECEDING) AS start_ordinal,
    row_number() OVER (PARTITION BY person_id, condition_concept_id ORDER BY event_date, event_type) AS overall_ord
  FROM (
    SELECT person_id, condition_concept_id, condition_start_date AS event_date, -1 AS event_type,
           row_number() OVER (PARTITION BY person_id, condition_concept_id ORDER BY condition_start_date) AS start_ordinal
    FROM cteConditionTarget
    UNION ALL
    SELECT person_id, condition_concept_id, date_add(condition_end_date, 30), 1 AS event_type, NULL   -- 30-day persistence window
    FROM cteConditionTarget
  ) rawdata
) e
WHERE (2 * e.start_ordinal) - e.overall_ord = 0;

CREATE OR REPLACE TEMPORARY VIEW cteConditionEnds AS
SELECT c.person_id, c.condition_concept_id, c.condition_start_date, min(e.end_date) AS era_end_date
FROM cteConditionTarget c
JOIN cteConditionEndDates e
  ON c.person_id = e.person_id AND c.condition_concept_id = e.condition_concept_id AND e.end_date >= c.condition_start_date
GROUP BY c.condition_occurrence_id, c.person_id, c.condition_concept_id, c.condition_start_date;

DELETE FROM condition_era WHERE person_id IN (SELECT person_id FROM era_persons);

INSERT INTO condition_era
SELECT
  pmod(xxhash64('condition_era', person_id, condition_concept_id, min(condition_start_date)), 9223372036854775807) + 1 AS condition_era_id,
  person_id,
  condition_concept_id,
  min(condition_start_date) AS condition_era_start_date,
  era_end_date AS condition_era_end_date,
  count(*) AS condition_occurrence_count
FROM cteConditionEnds
GROUP BY person_id, condition_concept_id, era_end_date;

-- COMMAND ----------

-- DBTITLE 1,DRUG_ERA
CREATE OR REPLACE TEMPORARY VIEW ctePreDrugTarget AS
SELECT
  d.drug_exposure_id,
  d.person_id,
  c.concept_id AS ingredient_concept_id,
  d.drug_exposure_start_date,
  coalesce(d.drug_exposure_end_date,
           date_add(d.drug_exposure_start_date, CAST(d.days_supply AS INT)),
           date_add(d.drug_exposure_start_date, 1)) AS drug_exposure_end_date
FROM drug_exposure d
JOIN era_persons ep ON ep.person_id = d.person_id
JOIN concept_ancestor ca ON ca.descendant_concept_id = d.drug_concept_id
JOIN concept c ON ca.ancestor_concept_id = c.concept_id
WHERE c.vocabulary_id IN ('RxNorm', 'RxNorm Extension')
  AND c.concept_class_id = 'Ingredient'
  AND d.drug_concept_id <> 0
  AND coalesce(d.days_supply, 0) >= 0;

-- overlapping exposures of the same ingredient become one sub-exposure (no persistence window yet)
CREATE OR REPLACE TEMPORARY VIEW cteSubExposureEndDates AS
SELECT person_id, ingredient_concept_id, event_date AS end_date
FROM (
  SELECT
    person_id, ingredient_concept_id, event_date, event_type,
    max(start_ordinal) OVER (PARTITION BY person_id, ingredient_concept_id ORDER BY event_date, event_type ROWS UNBOUNDED PRECEDING) AS start_ordinal,
    row_number() OVER (PARTITION BY person_id, ingredient_concept_id ORDER BY event_date, event_type) AS overall_ord
  FROM (
    SELECT person_id, ingredient_concept_id, drug_exposure_start_date AS event_date, -1 AS event_type,
           row_number() OVER (PARTITION BY person_id, ingredient_concept_id ORDER BY drug_exposure_start_date) AS start_ordinal
    FROM ctePreDrugTarget
    UNION ALL
    SELECT person_id, ingredient_concept_id, drug_exposure_end_date, 1 AS event_type, NULL
    FROM ctePreDrugTarget
  ) rawdata
) e
WHERE (2 * e.start_ordinal) - e.overall_ord = 0;

CREATE OR REPLACE TEMPORARY VIEW cteSubExposures AS
SELECT person_id, ingredient_concept_id, min(drug_exposure_start_date) AS sub_start_date, sub_end_date, count(*) AS drug_exposure_count
FROM (
  SELECT dt.drug_exposure_id, dt.person_id, dt.ingredient_concept_id, dt.drug_exposure_start_date, min(e.end_date) AS sub_end_date
  FROM ctePreDrugTarget dt
  JOIN cteSubExposureEndDates e
    ON dt.person_id = e.person_id AND dt.ingredient_concept_id = e.ingredient_concept_id AND e.end_date >= dt.drug_exposure_start_date
  GROUP BY dt.drug_exposure_id, dt.person_id, dt.ingredient_concept_id, dt.drug_exposure_start_date
) x
GROUP BY person_id, ingredient_concept_id, sub_end_date;

CREATE OR REPLACE TEMPORARY VIEW cteDrugEndDates AS
SELECT person_id, ingredient_concept_id, date_add(event_date, -30) AS end_date
FROM (
  SELECT
    person_id, ingredient_concept_id, event_date, event_type,
    max(start_ordinal) OVER (PARTITION BY person_id, ingredient_concept_id ORDER BY event_date, event_type ROWS UNBOUNDED PRECEDING) AS start_ordinal,
    row_number() OVER (PARTITION BY person_id, ingredient_concept_id ORDER BY event_date, event_type) AS overall_ord
  FROM (
    SELECT person_id, ingredient_concept_id, sub_start_date AS event_date, -1 AS event_type,
           row_number() OVER (PARTITION BY person_id, ingredient_concept_id ORDER BY sub_start_date) AS start_ordinal
    FROM cteSubExposures
    UNION ALL
    SELECT person_id, ingredient_concept_id, date_add(sub_end_date, 30), 1 AS event_type, NULL   -- 30-day persistence window
    FROM cteSubExposures
  ) rawdata
) e
WHERE (2 * e.start_ordinal) - e.overall_ord = 0;

CREATE OR REPLACE TEMPORARY VIEW cteDrugEraEnds AS
SELECT s.person_id, s.ingredient_concept_id, s.sub_start_date, s.sub_end_date, s.drug_exposure_count,
       datediff(s.sub_end_date, s.sub_start_date) AS days_exposed, min(e.end_date) AS era_end_date
FROM cteSubExposures s
JOIN cteDrugEndDates e
  ON s.person_id = e.person_id AND s.ingredient_concept_id = e.ingredient_concept_id AND e.end_date >= s.sub_start_date
GROUP BY s.person_id, s.ingredient_concept_id, s.sub_start_date, s.sub_end_date, s.drug_exposure_count;

DELETE FROM drug_era WHERE person_id IN (SELECT person_id FROM era_persons);

INSERT INTO drug_era
SELECT
  pmod(xxhash64('drug_era', person_id, ingredient_concept_id, min(sub_start_date)), 9223372036854775807) + 1 AS drug_era_id,
  person_id,
  ingredient_concept_id AS drug_concept_id,
  min(sub_start_date) AS drug_era_start_date,
  era_end_date AS drug_era_end_date,
  sum(drug_exposure_count) AS drug_exposure_count,
  datediff(era_end_date, min(sub_start_date)) - sum(days_exposed) AS gap_days
FROM cteDrugEraEnds
GROUP BY person_id, ingredient_concept_id, era_end_date;

-- COMMAND ----------

SELECT 'condition_era' AS era, count(*) AS n_eras, count(DISTINCT person_id) AS persons FROM condition_era
UNION ALL
SELECT 'drug_era', count(*), count(DISTINCT person_id) FROM drug_era;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Copyright / License info of the notebook. Copyright Databricks, Inc. [2026].  The source in this notebook is provided subject to the [Databricks License](https://databricks.com/db-license-source). Era logic adapted from OHDSI ETL-Synthea (Apache License 2.0).
