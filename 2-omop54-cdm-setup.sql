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

-- MAGIC %run ./_config

-- COMMAND ----------

-- DBTITLE 1,create the CDM schema
-- MAGIC %python
-- MAGIC # (Re)create the CDM schema. All CDM tables are Unity Catalog managed Delta tables.
-- MAGIC spark.sql(f"USE CATALOG {fq(catalog)}")
-- MAGIC spark.sql(f"DROP SCHEMA IF EXISTS {fq(catalog, cdm_schema)} CASCADE")
-- MAGIC spark.sql(
-- MAGIC     f"CREATE SCHEMA {fq(catalog, cdm_schema)} COMMENT 'OMOP Common Data Model v5.4 (OHDSI). Standardized vocabularies and clinical data, generated from the OHDSI specification.'"
-- MAGIC )
-- MAGIC spark.sql(f"USE SCHEMA {fq(cdm_schema)}")
-- MAGIC print(f"Creating OMOP CDM tables in {catalog}.{cdm_schema}")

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
  concept_id LONG NOT NULL COMMENT 'A unique identifier for each Concept across all domains.',
  concept_name STRING COMMENT 'An unambiguous, meaningful and descriptive name for the Concept.',
  domain_id STRING COMMENT 'A foreign key to the [DOMAIN](https://ohdsi.github.io/CommonDataModel/cdm54.html#domain) table the Concept belongs to. Foreign key to DOMAIN.domain_id.',
  vocabulary_id STRING COMMENT 'A foreign key to the [VOCABULARY](https://ohdsi.github.io/CommonDataModel/cdm54.html#vocabulary) table indicating from which source the Concept has been adapted. Foreign key to VOCABULARY.vocabulary_id.',
  concept_class_id STRING COMMENT 'The attribute or concept class of the Concept. Examples are \'Clinical Drug\', \'Ingredient\', \'Clinical Finding\' etc. Foreign key to CONCEPT_CLASS.concept_class_id.',
  standard_concept STRING COMMENT 'This flag determines where a Concept is a Standard Concept, i.e. is used in the data, a Classification Concept, or a non-standard Source Concept. The allowable values are \'S\' (Standard Concept) and \'C\' (Classification Concept), otherwise the content is NULL.',
  concept_code STRING COMMENT 'The concept code represents the identifier of the Concept in the source vocabulary, such as SNOMED-CT concept IDs, RxNorm RXCUIs etc. Note that concept codes are not unique across vocabularies.',
  valid_start_date DATE COMMENT 'The date when the Concept was first recorded. The default value is 1-Jan-1970, meaning, the Concept has no (known) date of inception.',
  valid_end_date DATE COMMENT 'The date when the Concept became invalid because it was deleted or superseded (updated) by a new concept. The default value is 31-Dec-2099, meaning, the Concept is valid until it becomes deprecated.',
  invalid_reason STRING COMMENT 'Reason the Concept was invalidated. Possible values are D (deleted), U (replaced with an update) or NULL when valid_end_date has the default value.'
) USING DELTA
CLUSTER BY (concept_id)
COMMENT 'The Standardized Vocabularies contains records, or Concepts, that uniquely identify each fundamental unit of meaning used to express clinical information in all domain tables of the CDM. Concepts are derived from vocabularies, which represent clinical information across a domain (e.g. conditions, drugs, procedures) through the use of codes and associated descriptions. Some Concepts are designated Standard Concepts, meaning these Concepts can be used as normative expressions of a clinical entity within the OMOP Common Data Model and standardized analytics. Each Standard Concept belongs to one Domain, which defines the location where the Concept would be expected to occur within the data tables of the CDM. Concepts can represent broad categories (\'Cardiovascular disease\'), detailed clinical elements (\'Myocardial infarction of the anterolateral wall\'), or modifying characteristics and attributes that define Concepts at various levels of detail (severity of a disease, associated morphol...'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized vocabularies',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#concept'
);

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
  vocabulary_concept_id LONG COMMENT 'A Concept that represents the Vocabulary the VOCABULARY record belongs to. Foreign key to CONCEPT.concept_id.'
) USING DELTA
COMMENT 'The VOCABULARY table includes a list of the Vocabularies integrated from various sources or created de novo in OMOP CDM. This reference table contains a single record for each Vocabulary and includes a descriptive name and other associated attributes for the Vocabulary. The primary purpose of the VOCABULARY table is to provide explicit information about specific vocabulary versions and the references to the sources from which they are asserted. Users can identify the version of a particular vocabulary used in the database, enabling consistency and reproducibility in data analysis. Besides, users can check the vocabulary release version in their CDM which refers to the vocabulary_id = \'None\'.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized vocabularies',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#vocabulary'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DOMAIN
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#domain)

-- COMMAND ----------

CREATE OR REPLACE TABLE DOMAIN (
  domain_id STRING NOT NULL COMMENT 'A unique key for each domain.',
  domain_name STRING COMMENT 'The name describing the Domain, e.g. Condition, Procedure, Measurement etc.',
  domain_concept_id LONG COMMENT 'A Concept representing the Domain Concept the DOMAIN record belongs to. Foreign key to CONCEPT.concept_id.'
) USING DELTA
COMMENT 'The DOMAIN table includes a list of OMOP-defined Domains to which the Concepts of the Standardized Vocabularies can belong. A Domain represents a clinical definition whereby we assign matching Concepts for the standardized fields in the CDM tables. For example, the Condition Domain contains Concepts that describe a patient condition, and these Concepts can only be used in the condition_concept_id field of the CONDITION_OCCURRENCE and CONDITION_ERA tables. This reference table is populated with a single record for each Domain, including a Domain ID and a descriptive name for every Domain. Users can leverage the DOMAIN table to explore the full spectrum of health-related data Domains available in the Standardized Vocabularies. Also, the information in the DOMAIN table may be used as a reference for mapping source data to OMOP domains, facilitating data harmonization and interoperability.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized vocabularies',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#domain'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONCEPT_CLASS
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_class)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONCEPT_CLASS (
  concept_class_id STRING NOT NULL COMMENT 'A unique key for each class.',
  concept_class_name STRING COMMENT 'The name describing the Concept Class, e.g. Clinical Finding, Ingredient, etc.',
  concept_class_concept_id LONG COMMENT 'A Concept that represents the Concept Class. Foreign key to CONCEPT.concept_id.'
) USING DELTA
COMMENT 'The CONCEPT_CLASS table includes semantic categories that reference the source structure of each Vocabulary. Concept Classes represent so-called horizontal (e.g. MedDRA, RxNorm) or vertical levels (e.g. SNOMED) of the vocabulary structure. Vocabularies without any Concept Classes, such as HCPCS, use the vocabulary_id as the Concept Class. This reference table is populated with a single record for each Concept Class, which includes a Concept Class ID and a fully specified Concept Class name. Users can utilize the CONCEPT_CLASS table to explore the different classes or categories of concepts within the OHDSI vocabularies.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized vocabularies',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_class'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONCEPT_RELATIONSHIP
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_relationship)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONCEPT_RELATIONSHIP (
  concept_id_1 LONG COMMENT 'Foreign key to CONCEPT.concept_id.',
  concept_id_2 LONG COMMENT 'Foreign key to CONCEPT.concept_id.',
  relationship_id STRING COMMENT 'The relationship between CONCEPT_ID_1 and CONCEPT_ID_2. Please see the [Vocabulary Conventions](https://ohdsi.github.io/CommonDataModel/dataModelConventions.html#concept_relationships). for more information. Foreign key to RELATIONSHIP.relationship_id.',
  valid_start_date DATE COMMENT 'The date when the relationship is first recorded.',
  valid_end_date DATE COMMENT 'The date when the relationship is invalidated.',
  invalid_reason STRING COMMENT 'Reason the relationship was invalidated. Possible values are \'D\' (deleted), \'U\' (updated) or NULL.'
) USING DELTA
CLUSTER BY (concept_id_1)
COMMENT 'The CONCEPT_RELATIONSHIP table contains records that define relationships between any two Concepts and the nature or type of the relationship. This table captures various types of relationships, including hierarchical, associative, and other semantic connections, enabling comprehensive analysis and interpretation of clinical concepts. Every kind of relationship is defined in the RELATIONSHIP table. The CONCEPT_RELATIONSHIP table can be used to explore hierarchical or attribute relationships between concepts to understand the hierarchical structure of clinical concepts and uncover implicit connections and associations within healthcare data. For example, users can utilize mapping relationships (\'Maps to\') to harmonize data from different sources and terminologies, enabling interoperability and data integration across disparate datasets.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized vocabularies',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_relationship'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### RELATIONSHIP
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#relationship)

-- COMMAND ----------

CREATE OR REPLACE TABLE RELATIONSHIP (
  relationship_id STRING NOT NULL COMMENT 'The type of relationship captured by the relationship record.',
  relationship_name STRING,
  is_hierarchical STRING COMMENT 'Defines whether a relationship defines concepts into classes or hierarchies. Values are 1 for hierarchical relationship or 0 if not.',
  defines_ancestry STRING COMMENT 'Defines whether a hierarchical relationship contributes to the concept_ancestor table. These are subsets of the hierarchical relationships. Valid values are 1 or 0.',
  reverse_relationship_id STRING COMMENT 'The identifier for the relationship used to define the reverse relationship between two concepts.',
  relationship_concept_id LONG COMMENT 'A foreign key that refers to an identifier in the [CONCEPT](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept) table for the unique relationship concept. Foreign key to CONCEPT.concept_id.'
) USING DELTA
COMMENT 'The RELATIONSHIP table provides a reference list of all types of relationships that can be used to associate any two Concepts in the CONCEPT_RELATIONSHIP table, the respective reverse relationships, and their hierarchical characteristics. Note, that Concepts representing relationships between the clinical facts, used for filling in the FACT_RELATIONSHIP table are stored in the CONCEPT table and belong to the Relationship Domain. Users can leverage the RELATIONSHIP table to explore the full list of direct and reverse relationships within the OMOP vocabulary system. Also, users can get insight into how these relationships can be used in ETL, cohort creation, and other tasks according to their ancestral characteristics.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized vocabularies',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#relationship'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONCEPT_SYNONYM
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_synonym)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONCEPT_SYNONYM (
  concept_id LONG COMMENT 'Foreign key to CONCEPT.concept_id.',
  concept_synonym_name STRING,
  language_concept_id LONG COMMENT 'Foreign key to CONCEPT.concept_id.'
) USING DELTA
CLUSTER BY (concept_id)
COMMENT 'The CONCEPT_SYNONYM table captures alternative terms, synonyms, and translations of Concept Name into various languages linked to specific concepts, providing users with a comprehensive view of how Concepts may be expressed or referenced. Users can leverage the CONCEPT_SYNONYM table to expand search capabilities and improve query accuracy by incorporating synonymous terms into data analysis and retrieval processes. Also, users can enhance their mapping efforts between local terminologies and standardized concepts by identifying synonymous terms associated with concepts in the CONCEPT_SYNONYM table.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized vocabularies',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_synonym'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONCEPT_ANCESTOR
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_ancestor)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONCEPT_ANCESTOR (
  ancestor_concept_id LONG COMMENT 'The Concept Id for the higher-level concept that forms the ancestor in the relationship. Foreign key to CONCEPT.concept_id.',
  descendant_concept_id LONG COMMENT 'The Concept Id for the lower-level concept that forms the descendant in the relationship. Foreign key to CONCEPT.concept_id.',
  min_levels_of_separation LONG COMMENT 'The minimum separation in number of levels of hierarchy between ancestor and descendant concepts. This is an attribute that is used to simplify hierarchic analysis.',
  max_levels_of_separation LONG COMMENT 'The maximum separation in number of levels of hierarchy between ancestor and descendant concepts. This is an attribute that is used to simplify hierarchic analysis.'
) USING DELTA
CLUSTER BY (ancestor_concept_id)
COMMENT 'The CONCEPT_ANCESTOR table is designed to simplify observational analysis by providing the complete hierarchical relationships between Concepts. Only direct parent-child relationships between Concepts are stored in the CONCEPT_RELATIONSHIP table. To determine higher-level ancestry connections, all individual direct relationships would have to be navigated at analysis time. The CONCEPT_ANCESTOR table includes records for all parent-child relationships, as well as grandparent-grandchild relationships and those of any other level of lineage for Standard or Classification concepts. Using the CONCEPT_ANCESTOR table allows for querying for all descendants of a hierarchical concept, and the other way around. For example, drug ingredients and drug products, beneath them in the hierarchy, are all descendants of a drug class ancestor. This table is entirely derived from the CONCEPT, CONCEPT_RELATIONSHIP, and RELATIONSHIP tables. The CONCEPT_ANCESTOR table can be used to explore the hierarchic...'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized vocabularies',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_ancestor'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### SOURCE_TO_CONCEPT_MAP
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#source_to_concept_map)

-- COMMAND ----------

CREATE OR REPLACE TABLE SOURCE_TO_CONCEPT_MAP (
  source_code STRING COMMENT 'The source code being translated into a Standard Concept.',
  source_concept_id LONG COMMENT 'A foreign key to the Source Concept that is being translated into a Standard Concept. ETL convention: This is either 0 or should be a number above 2 billion, which are the Concepts reserved for site-specific codes and mappings. Foreign key to CONCEPT.concept_id.',
  source_vocabulary_id STRING COMMENT 'A foreign key to the VOCABULARY table defining the vocabulary of the source code that is being translated to a Standard Concept.',
  source_code_description STRING COMMENT 'An optional description for the source code. This is included as a convenience to compare the description of the source code to the name of the concept.',
  target_concept_id LONG COMMENT 'The target Concept to which the source code is being mapped. Foreign key to CONCEPT.concept_id.',
  target_vocabulary_id STRING COMMENT 'The Vocabulary of the target Concept. Foreign key to VOCABULARY.vocabulary_id.',
  valid_start_date DATE COMMENT 'The date when the mapping instance was first recorded.',
  valid_end_date DATE COMMENT 'The date when the mapping instance became invalid because it was deleted or superseded (updated) by a new relationship. Default value is 31-Dec-2099.',
  invalid_reason STRING COMMENT 'Reason the mapping instance was invalidated. Possible values are D (deleted), U (replaced with an update) or NULL when valid_end_date has the default value.'
) USING DELTA
CLUSTER BY (source_code)
COMMENT 'The source to concept map table is recommended for use in ETL processes to maintain local source codes which are not available as Concepts in the Standardized Vocabularies, and to establish mappings for each source code into a Standard Concept as target_concept_ids that can be used to populate the Common Data Model tables. The SOURCE_TO_CONCEPT_MAP table is no longer populated with content within the Standardized Vocabularies published to the OMOP community. **There are OHDSI tools to help you populate this table; [Usagi](https://github.com/OHDSI/Usagi) and [Perseus](https://github.com/ohdsi/Perseus). You can read more about OMOP vocabulary mapping in [The Book of OHDSI Chapter 6.3](https://ohdsi.github.io/TheBookOfOhdsi/ExtractTransformLoad.html#step-2-create-the-code-mappings).**'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized vocabularies',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#source_to_concept_map'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DRUG_STRENGTH
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_strength)

-- COMMAND ----------

CREATE OR REPLACE TABLE DRUG_STRENGTH (
  drug_concept_id LONG COMMENT 'The Concept representing the Branded Drug or Clinical Drug Product. Foreign key to CONCEPT.concept_id.',
  ingredient_concept_id LONG COMMENT 'The Concept representing the active ingredient contained within the drug product. ETL convention: Combination Drugs will have more than one record in this table, one for each active Ingredient. Foreign key to CONCEPT.concept_id.',
  amount_value DOUBLE COMMENT 'The numeric value or the amount of active ingredient contained within the drug product.',
  amount_unit_concept_id LONG COMMENT 'The Concept representing the Unit of measure for the amount of active ingredient contained within the drug product. Foreign key to CONCEPT.concept_id.',
  numerator_value DOUBLE COMMENT 'The concentration of the active ingredient contained within the drug product.',
  numerator_unit_concept_id LONG COMMENT 'The Concept representing the Unit of measure for the concentration of active ingredient. Foreign key to CONCEPT.concept_id.',
  denominator_value DOUBLE COMMENT 'The amount of total liquid (or other divisible product, such as ointment, gel, spray, etc.).',
  denominator_unit_concept_id LONG COMMENT 'The Concept representing the denominator unit for the concentration of active ingredient. Foreign key to CONCEPT.concept_id.',
  box_size LONG COMMENT 'The number of units of Clinical Branded Drug or Quantified Clinical or Branded Drug contained in a box as dispensed to the patient.',
  valid_start_date DATE COMMENT 'The date when the Concept was first recorded. The default value is 1-Jan-1970.',
  valid_end_date DATE COMMENT 'The date when then Concept became invalid.',
  invalid_reason STRING COMMENT 'Reason the concept was invalidated. Possible values are D (deleted), U (replaced with an update) or NULL when valid_end_date has the default value.'
) USING DELTA
CLUSTER BY (drug_concept_id)
COMMENT 'The DRUG_STRENGTH table contains structured content about the amount or concentration and associated units of a specific ingredient contained within a particular drug product. This table is supplemental information to support standardized analysis of drug utilization.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized vocabularies',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_strength'
);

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
  cdm_version_concept_id LONG COMMENT 'The Concept Id representing the version of the CDM. ETL convention: You can find all concepts that represent the CDM versions using the query: `SELECT * FROM CONCEPT WHERE VOCABULARY_ID = \'CDM\' AND CONCEPT_CLASS = \'CDM\'` Foreign key to CONCEPT.concept_id.',
  vocabulary_version STRING COMMENT 'Version of the OMOP standardised vocabularies loaded ETL convention: You can find the version of your Vocabulary using the query: `SELECT vocabulary_version from vocabulary where vocabulary_id = \'None\'`'
) USING DELTA
COMMENT 'The CDM_SOURCE table contains detail about the source database and the process used to transform the data into the OMOP Common Data Model.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized metadata',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#cdm_source'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### METADATA
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#metadata)

-- COMMAND ----------

CREATE OR REPLACE TABLE METADATA (
  metadata_id LONG NOT NULL COMMENT 'The unique key given to a Metadata record. ETL convention: Attribute value is auto-generated',
  metadata_concept_id LONG COMMENT 'Foreign key to CONCEPT.concept_id.',
  metadata_type_concept_id LONG COMMENT 'Foreign key to CONCEPT.concept_id.',
  name STRING,
  value_as_string STRING,
  value_as_concept_id LONG COMMENT 'Foreign key to CONCEPT.concept_id.',
  value_as_number DOUBLE COMMENT 'This is the numerical value of the result of the Metadata, if applicable and available. It is not expected that all Metadata will have numeric results, rather, this field is here to house values should they exist.',
  metadata_date DATE,
  metadata_datetime TIMESTAMP
) USING DELTA
COMMENT 'The METADATA table contains metadata information about a dataset that has been transformed to the OMOP Common Data Model.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized metadata',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#metadata'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Standardized clinical data

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### PERSON
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#person)

-- COMMAND ----------

CREATE OR REPLACE TABLE PERSON (
  person_id LONG NOT NULL COMMENT 'It is assumed that every person with a different unique identifier is in fact a different person and should be treated independently. ETL convention: Any person linkage that needs to occur to uniquely identify Persons ought to be done prior to writing this table. This identifier can be the original id from the source data provided if it is an integer, otherwise it can be an autogenerated number.',
  gender_concept_id LONG COMMENT 'This field is meant to capture the biological sex at birth of the Person. This field should not be used to study gender identity issues. ETL convention: Use the gender or sex value present in the data under the assumption that it is the biological sex at birth. If the source data captures gender identity it should be stored in the [OBSERVATION](https://ohdsi.github.io/CommonDataModel/cdm54.html#observation) table. [Accepted gender concepts](http://athena.ohdsi.org/search-terms/terms?domain=Gender&standardConcept=Standard&page=1&pageSize=15&query=). Please refer to the [THEMIS repository](https://ohdsi.github.io/Themis/tag_gender_concept_id.html) for detailed conventions on how to populate this field. Foreign key to CONCEPT.concept_id.',
  year_of_birth LONG COMMENT 'Compute age using year_of_birth. ETL convention: For data sources with date of birth, the year should be extracted. If no year of birth is available all the person\'s data should be dropped from the CDM instance. For additional information on how to populate this field, please refer to the [THEMIS repository](https://ohdsi.github.io/Themis/tag_year_of_birth.html).',
  month_of_birth LONG COMMENT 'ETL convention: For data sources that provide the precise date of birth, the month should be extracted and stored in this field.',
  day_of_birth LONG COMMENT 'ETL convention: For data sources that provide the precise date of birth, the day should be extracted and stored in this field.',
  birth_datetime TIMESTAMP COMMENT 'ETL convention: This field is not required but highly encouraged. For data sources that provide the precise datetime of birth, that value should be stored in this field. For more information on how to populate this field, please refer to the [THEMIS repository](https://ohdsi.github.io/Themis/person.html).',
  race_concept_id LONG COMMENT 'This field captures race or ethnic background of the person. ETL convention: Only use this field if you have information about race or ethnic background. The Vocabulary contains Concepts about the main races and ethnic backgrounds in a hierarchical system. Due to the imprecise nature of human races and ethnic backgrounds, this is not a perfect system. Mixed races are not supported. If a clear race or ethnic background cannot be established, use Concept_Id 0. [Accepted Race Concepts](http://athena.ohdsi.org/search-terms/terms?domain=Race&standardConcept=Standard&page=1&pageSize=15&query=). Foreign key to CONCEPT.concept_id.',
  ethnicity_concept_id LONG COMMENT 'This field captures Ethnicity as defined by the Office of Management and Budget (OMB) of the US Government: it distinguishes only between "Hispanic" and "Not Hispanic". Races and ethnic backgrounds are not stored here. ETL convention: Only use this field if you have US-based data and a source of this information. Do not attempt to infer Ethnicity from the race or ethnic background of the Person. [Accepted ethnicity concepts](http://athena.ohdsi.org/search-terms/terms?domain=Ethnicity&standardConcept=Standard&page=1&pageSize=15&query=) Foreign key to CONCEPT.concept_id.',
  location_id LONG COMMENT 'The location refers to the physical address of the person. This field should capture the last known location of the person. ETL convention: Put the location_id from the [LOCATION](https://ohdsi.github.io/CommonDataModel/cdm54.html#location) table here that represents the most granular location information for the person. For additional information on how to populate this field, please refer to the [THEMIS repository](https://ohdsi.github.io/Themis/populate_person_location_id.html). Foreign key to LOCATION.location_id.',
  provider_id LONG COMMENT 'The Provider refers to the last known primary care provider (General Practitioner). ETL convention: Put the provider_id from the [PROVIDER](https://ohdsi.github.io/CommonDataModel/cdm54.html#provider) table of the last known general practitioner of the person. If there are multiple providers, it is up to the ETL to decide which to put here. Foreign key to PROVIDER.provider_id.',
  care_site_id LONG COMMENT 'The Care Site refers to where the Provider typically provides the primary care. Foreign key to CARE_SITE.care_site_id.',
  person_source_value STRING COMMENT 'Use this field to link back to persons in the source data. This is typically used for error checking of ETL logic. ETL convention: Some use cases require the ability to link back to persons in the source data. This field allows for the storing of the person value as it appears in the source. This field is not required but strongly recommended.',
  gender_source_value STRING COMMENT 'This field is used to store the biological sex of the person from the source data. It is not intended for use in standard analytics but for reference only. ETL convention: Put the assigned sex at birth of the person as it appears in the source data.',
  gender_source_concept_id LONG COMMENT 'Due to the small number of options, this tends to be zero. ETL convention: If the source data codes assigned sex at birth in a non-standard vocabulary, store the concept_id here. Foreign key to CONCEPT.concept_id.',
  race_source_value STRING COMMENT 'This field is used to store the race of the person from the source data. It is not intended for use in standard analytics but for reference only. ETL convention: Put the race of the person as it appears in the source data.',
  race_source_concept_id LONG COMMENT 'Due to the small number of options, this tends to be zero. ETL convention: If the source data codes race in an OMOP supported vocabulary store the concept_id here. Foreign key to CONCEPT.concept_id.',
  ethnicity_source_value STRING COMMENT 'This field is used to store the ethnicity of the person from the source data. It is not intended for use in standard analytics but for reference only. ETL convention: If the person has an ethnicity other than the OMB standard of "Hispanic" or "Not Hispanic" store that value from the source data here.',
  ethnicity_source_concept_id LONG COMMENT 'Due to the small number of options, this tends to be zero. ETL convention: If the source data codes ethnicity in an OMOP supported vocabulary, store the concept_id here. Foreign key to CONCEPT.concept_id.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'This table serves as the central identity management for all Persons in the database. It contains records that uniquely identify each person or patient, and some demographic information. All records in this table are independent Persons.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#person',
  'omop.ohdsi.etl_conventions' = 'All Persons in a database needs one record in this table, unless they fail data quality requirements specified in the ETL. Persons with no Events should have a record nonetheless. If more than one data source contributes Events to the database, Persons must be reconciled, if possible, across the sources to create one single record per Person. The content of the BIRTH_DATETIME must be equivalent to the content of BIRTH_DAY, BIRTH_MONTH and BIRTH_YEAR.<br><br>For detailed conventions for how to populate this table, please refer to the [THEMIS repository](https://ohdsi.github.io/Themis/person.html).'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### OBSERVATION_PERIOD
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#observation_period)

-- COMMAND ----------

CREATE OR REPLACE TABLE OBSERVATION_PERIOD (
  observation_period_id LONG NOT NULL COMMENT 'A Person can have multiple discrete Observation Periods which are identified by the Observation_Period_Id. ETL convention: Assign a unique observation_period_id to each discrete Observation Period for a Person.',
  person_id LONG COMMENT 'The Person ID of the PERSON record for which the Observation Period is recorded. Foreign key to PERSON.person_id.',
  observation_period_start_date DATE COMMENT 'Use this date to determine the start date of the Observation Period. ETL convention: It is often the case that the idea of Observation Periods does not exist in source data. In those cases, the observation_period_start_date can be inferred as the earliest Event date available for the Person. In insurance claim data, the Observation Period can be considered as the time period the Person is enrolled with a payer. If a Person switches plans but stays with the same payer, and therefore capturing of data continues, that change would be captured in [PAYER_PLAN_PERIOD](https://ohdsi.github.io/CommonDataModel/cdm54.html#payer_plan_period).',
  observation_period_end_date DATE COMMENT 'Use this date to determine the end date of the period for which we can assume that all events for a Person are recorded. ETL convention: It is often the case that the idea of Observation Periods does not exist in source data. In those cases, the observation_period_end_date can be inferred as the last Event date available for the Person. In insurance claim data, the Observation Period can be considered as the time period the Person is enrolled with a payer.',
  period_type_concept_id LONG COMMENT 'This field can be used to determine the provenance of the Observation Period as in whether the period was determined from an insurance enrollment file, EHR healthcare encounters, or other sources. ETL convention: Choose the observation_period_type_concept_id that best represents how the period was determined. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Type+Concept&standardConcept=Standard&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'This table contains records which define spans of time during which two conditions are expected to hold: (i) Clinical Events that happened to the Person are recorded in the Event tables, and (ii) absence of records indicate such Events did not occur during this span of time. For each Person, one or more OBSERVATION_PERIOD records may be present, but they will not overlap or be back to back to each other. Events may exist outside all of the time spans of the OBSERVATION_PERIOD records for a patient, however, absence of an Event outside these time spans cannot be construed as evidence of absence of an Event. Incidence or prevalence rates should only be calculated for the time of active OBSERVATION_PERIOD records. When constructing cohorts, outside Events can be used for inclusion criteria definition, but without any guarantee for the performance of these criteria. Also, OBSERVATION_PERIOD records can be as short as a single day, greatly disturbing the denominator of any rate calculati...'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#observation_period',
  'omop.ohdsi.etl_conventions' = 'Each Person needs to have at least one OBSERVATION_PERIOD record, which should represent time intervals with a high capture rate of Clinical Events. Some source data have very similar concepts, such as enrollment periods in insurance claims data. In other source data such as most EHR systems these time spans need to be inferred under a set of assumptions. It is the discretion of the ETL developer to define these assumptions. In many ETL solutions the start date of the first occurrence or the first high quality occurrence of a Clinical Event (Condition, Drug, Procedure, Device, Measurement, Visit) is defined as the start of the OBSERVATION_PERIOD record, and the end date of the last occurrence of last high quality occurrence of a Clinical Event, or the end of the database period becomes the end of the OBSERVATION_PERIOD for each Person. If a Person only has a single Clinical Event the OBSERVATION_PERIOD record can be as short as one day. Depending on these definitions it is possible that Clinical Events fall outside the time spans defined by OBSERVATION_PERIOD records. Family history or history of Clinical Events generally are not used to generate OBSERVATION_PERIOD records around the time they are referring to. Any two overlapping or adjacent OBSERVATION_PERIOD records have to be merged into one.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### VISIT_OCCURRENCE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_occurrence)

-- COMMAND ----------

CREATE OR REPLACE TABLE VISIT_OCCURRENCE (
  visit_occurrence_id LONG NOT NULL COMMENT 'Use this to identify unique interactions between a person and the health care system. This identifier links across the other CDM event tables to associate events with a visit. ETL convention: This should be populated by creating a unique identifier for each unique interaction between a person and the healthcare system where the person receives a medical good or service over a span of time.',
  person_id LONG COMMENT 'Foreign key to PERSON.person_id.',
  visit_concept_id LONG COMMENT 'This field contains a concept id representing the kind of visit, like inpatient or outpatient. All concepts in this field should be standard and belong to the Visit domain. ETL convention: Populate this field based on the kind of visit that took place for the person. For example this could be "Inpatient Visit", "Outpatient Visit", "Ambulatory Visit", etc. This table will contain standard concepts in the Visit domain. These concepts are arranged in a hierarchical structure to facilitate cohort definitions by rolling up to generally familiar Visits adopted in most healthcare systems worldwide. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Visit&standardConcept=Standard&page=1&pageSize=15&query=). Foreign key to CONCEPT.concept_id.',
  visit_start_date DATE COMMENT 'For inpatient visits, the start date is typically the admission date. For outpatient visits the start date and end date will be the same. ETL convention: When populating VISIT_START_DATE, you should think about the patient experience to make decisions on how to define visits. In the case of an inpatient visit this should be the date the patient was admitted to the hospital or institution. In all other cases this should be the date of the patient-provider interaction. If this information is not available the record should be dropped.',
  visit_start_datetime TIMESTAMP COMMENT 'ETL convention: If no time is given for the start date of a visit, set to NULL.',
  visit_end_date DATE COMMENT 'For inpatient visits the end date is typically the discharge date. If a Person is still an inpatient in the hospital at the time of the data extract and does not have a visit_end_date, then set the visit_end_date to the date of the data pull. ETL convention: Visit end dates are mandatory. If end dates are not provided in the source there are three ways in which to derive them: - Outpatient Visit: visit_end_datetime = visit_start_datetime - Emergency Room Visit: visit_end_datetime = visit_start_datetime - Inpatient Visit: Usually there is information about discharge. If not, you should be able to derive the end date from the sudden decline of activity or from the absence of inpatient procedures/drugs. - Non-hospital institution Visits: Particularly for claims data, if end dates are not provided assume the visit is for the duration of month that it occurs. - For Inpatient Visits ongoing at the date of ETL, put date of processing the data into visit_end_datetime - All other Visits: vis...',
  visit_end_datetime TIMESTAMP COMMENT 'If a Person is still an inpatient in the hospital at the time of the data extract and does not have a visit_end_datetime, then set the visit_end_datetime to the datetime of the data pull. ETL convention: If no time is given for the end date of a visit, set to NULL.',
  visit_type_concept_id LONG COMMENT 'Use this field to understand the provenance of the visit record, or where the record comes from. ETL convention: Populate this field based on the provenance of the visit record, as in whether it came from an EHR record or billing claim. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Type+Concept&standardConcept=Standard&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.',
  provider_id LONG COMMENT 'There will only be one provider per visit record and the ETL document should clearly state how they were chosen (attending, admitting, etc.). If there are multiple providers associated with a visit in the source, this can be reflected in the event tables (CONDITION_OCCURRENCE, PROCEDURE_OCCURRENCE, etc.) or in the VISIT_DETAIL table. ETL convention: If there are multiple providers associated with a visit, you will need to choose which one to put here. The additional providers can be stored in the [VISIT_DETAIL](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_detail) table. Foreign key to PROVIDER.provider_id.',
  care_site_id LONG COMMENT 'This field provides information about the Care Site where the Visit took place. ETL convention: There should only be one Care Site associated with a Visit. Foreign key to CARE_SITE.care_site_id.',
  visit_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the kind of visit that took place (inpatient, outpatient, emergency, etc.) ETL convention: If there is information about the kind of visit in the source data that value should be stored here. If a visit is an amalgamation of visits from the source then use a hierarchy to choose the visit source value, such as IP -> ER-> OP. This should line up with the logic chosen to determine how visits are created.',
  visit_source_concept_id LONG COMMENT 'ETL convention: If the visit source value is coded in the source data using an OMOP supported vocabulary put the concept id representing the source value here. Foreign key to CONCEPT.concept_id.',
  admitted_from_concept_id LONG COMMENT 'Use this field to determine where the patient was admitted from. This concept is part of the visit domain and can indicate if a patient was admitted to the hospital from a long-term care facility, for example. ETL convention: If available, map the admitted_from_source_value to a standard concept in the visit domain. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Visit&standardConcept=Standard&page=1&pageSize=15&query=). If a person was admitted from home or was self-referred, set this to 0. Foreign key to CONCEPT.concept_id.',
  admitted_from_source_value STRING COMMENT 'ETL convention: This information may be called something different in the source data but the field is meant to contain a value indicating where a person was admitted from. Typically this applies only to visits that have a length of stay, like inpatient visits or long-term care visits.',
  discharged_to_concept_id LONG COMMENT 'Use this field to determine where the patient was discharged to after a visit. This concept is part of the visit domain and can indicate if a patient was transferred to another hospital or sent to a long-term care facility, for example. It is assumed that a person is discharged to home therefore there is not a standard concept id for "home". Use concept id = 0 when a person is discharged to home. ETL convention: If available, map the discharged_to_source_value to a standard concept in the visit domain. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Visit&standardConcept=Standard&page=1&pageSize=15&query=). Foreign key to CONCEPT.concept_id.',
  discharged_to_source_value STRING COMMENT 'ETL convention: This information may be called something different in the source data but the field is meant to contain a value indicating where a person was discharged to after a visit, as in they went home or were moved to long-term care. Typically this applies only to visits that have a length of stay of a day or more.',
  preceding_visit_occurrence_id LONG COMMENT 'Use this field to find the visit that occurred for the person prior to the given visit. There could be a few days or a few years in between. ETL convention: This field can be used to link a visit immediately preceding the current visit. Note this is not symmetrical, and there is no such thing as a "following_visit_id". Foreign key to VISIT_OCCURRENCE.visit_occurrence_id.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'This table contains Events where Persons engage with the healthcare system for a duration of time. They are often also called "Encounters". Visits are defined by a configuration of circumstances under which they occur, such as (i) whether the patient comes to a healthcare institution, the other way around, or the interaction is remote, (ii) whether and what kind of trained medical staff is delivering the service during the Visit, and (iii) whether the Visit is transient or for a longer period involving a stay in bed. The configuration defining the Visit are described by Concepts in the Visit Domain, which form a hierarchical structure, but rolling up to generally familiar Visits adopted in most healthcare systems worldwide: - [Inpatient Visit](https://athena.ohdsi.org/search-terms/terms/9201): Person visiting hospital, at a Care Site, in bed, for duration of more than one day, with physicians and other Providers permanently available to deliver service around the clock - [Emergency...'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_occurrence',
  'omop.ohdsi.etl_conventions' = 'Visits can be derived easily if the source data contain coding systems for Place of Service or Procedures, like CPT codes for well visits. In those cases, the codes can be looked up and mapped to a Standard Visit Concept. Otherwise, Visit Concepts have to be identified in the ETL process. This table will contain concepts in the Visit domain. These concepts are arranged in a hierarchical structure to facilitate cohort definitions by rolling up to generally familiar Visits adopted in most healthcare systems worldwide. Visits can be adjacent to each other, i.e. the end date of one can be identical with the start date of the other. As a consequence, more than one-day Visits or their descendants can be recorded for the same day. Multi-day visits must not overlap, i.e. share days other than start and end days. It is often the case that some logic should be written for how to define visits and how to assign Visit_Concept_Id. For example, in US claims outpatient visits that appear to occur within the time period of an inpatient visit can be rolled into one with the same Visit_Occurrence_Id. In EHR data inpatient visits that are within one day of each other may be strung together to create one visit. It will all depend on the source data and how encounter records should be translated to visit occurrences. Providers can be associated with a Visit through the PROVIDER_ID field, or indirectly through PROCEDURE_OCCURRENCE records linked both to the VISIT and PROVIDER tables.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### VISIT_DETAIL
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_detail)

-- COMMAND ----------

CREATE OR REPLACE TABLE VISIT_DETAIL (
  visit_detail_id LONG NOT NULL COMMENT 'Use this to identify unique interactions between a person and the health care system. This identifier links across the other CDM event tables to associate events with a visit detail. ETL convention: This should be populated by creating a unique identifier for each unique interaction between a person and the healthcare system where the person receives a medical good or service over a span of time.',
  person_id LONG COMMENT 'Foreign key to PERSON.person_id.',
  visit_detail_concept_id LONG COMMENT 'This field contains a concept id representing the kind of visit detail, like inpatient or outpatient. All concepts in this field should be standard and belong to the Visit domain. ETL convention: Populate this field based on the kind of visit that took place for the person. For example this could be "Inpatient Visit", "Outpatient Visit", "Ambulatory Visit", etc. This table will contain standard concepts in the Visit domain. These concepts are arranged in a hierarchical structure to facilitate cohort definitions by rolling up to generally familiar Visits adopted in most healthcare systems worldwide. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Visit&standardConcept=Standard&page=1&pageSize=15&query=). Foreign key to CONCEPT.concept_id.',
  visit_detail_start_date DATE COMMENT 'This is the date of the start of the encounter. This may or may not be equal to the date of the Visit the Visit Detail is associated with. ETL convention: When populating VISIT_DETAIL_START_DATE, you should think about the patient experience to make decisions on how to define visits. Most likely this should be the date of the patient-provider interaction.',
  visit_detail_start_datetime TIMESTAMP COMMENT 'ETL convention: If no time is given for the start date of a visit, set to NULL.',
  visit_detail_end_date DATE COMMENT 'This the end date of the patient-provider interaction. If a Person is still an inpatient in the hospital at the time of the data extract and does not have a visit_end_date, then set the visit_end_date to the date of the data pull. ETL convention: Visit Detail end dates are mandatory. If end dates are not provided in the source there are three ways in which to derive them:<br> - Outpatient Visit Detail: visit_detail_end_datetime = visit_detail_start_datetime - Emergency Room Visit Detail: visit_detail_end_datetime = visit_detail_start_datetime - Inpatient Visit Detail: Usually there is information about discharge. If not, you should be able to derive the end date from the sudden decline of activity or from the absence of inpatient procedures/drugs. - Non-hospital institution Visit Details: Particularly for claims data, if end dates are not provided assume the visit is for the duration of month that it occurs.<br> For Inpatient Visit Details ongoing at the date of ETL, put date of pro...',
  visit_detail_end_datetime TIMESTAMP COMMENT 'If a Person is still an inpatient in the hospital at the time of the data extract and does not have a visit_end_datetime, then set the visit_end_datetime to the datetime of the data pull. ETL convention: If no time is given for the end date of a visit, set to NULL.',
  visit_detail_type_concept_id LONG COMMENT 'Use this field to understand the provenance of the visit detail record, or where the record comes from. ETL convention: Populate this field based on the provenance of the visit detail record, as in whether it came from an EHR record or billing claim. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Type+Concept&standardConcept=Standard&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.',
  provider_id LONG COMMENT 'There will only be one provider per **visit** record and the ETL document should clearly state how they were chosen (attending, admitting, etc.). This is a typical reason for leveraging the VISIT_DETAIL table as even though each VISIT_DETAIL record can only have one provider, there is no limit to the number of VISIT_DETAIL records that can be associated to a VISIT_OCCURRENCE record. ETL convention: The additional providers associated to a Visit can be stored in this table where each VISIT_DETAIL record represents a different provider. Foreign key to PROVIDER.provider_id.',
  care_site_id LONG COMMENT 'This field provides information about the Care Site where the Visit Detail took place. ETL convention: There should only be one Care Site associated with a Visit Detail. Foreign key to CARE_SITE.care_site_id.',
  visit_detail_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the kind of visit detail that took place (inpatient, outpatient, emergency, etc.) ETL convention: If there is information about the kind of visit detail in the source data that value should be stored here. If a visit is an amalgamation of visits from the source then use a hierarchy to choose the VISIT_DETAIL_SOURCE_VALUE, such as IP -> ER-> OP. This should line up with the logic chosen to determine how visits are created.',
  visit_detail_source_concept_id LONG COMMENT 'ETL convention: If the VISIT_DETAIL_SOURCE_VALUE is coded in the source data using an OMOP supported vocabulary put the concept id representing the source value here. Foreign key to CONCEPT.concept_id.',
  admitted_from_concept_id LONG COMMENT 'Use this field to determine where the patient was admitted from. This concept is part of the visit domain and can indicate if a patient was admitted to the hospital from a long-term care facility, for example. ETL convention: If available, map the admitted_from_source_value to a standard concept in the visit domain. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Visit&standardConcept=Standard&page=1&pageSize=15&query=). If a person was admitted from home or was self-referred, set this to 0. Foreign key to CONCEPT.concept_id.',
  admitted_from_source_value STRING COMMENT 'ETL convention: This information may be called something different in the source data but the field is meant to contain a value indicating where a person was admitted from. Typically this applies only to visits that have a length of stay, like inpatient visits or long-term care visits.',
  discharged_to_source_value STRING COMMENT 'ETL convention: This information may be called something different in the source data but the field is meant to contain a value indicating where a person was discharged to after a visit, as in they went home or were moved to long-term care. Typically this applies only to visits that have a length of stay of a day or more.',
  discharged_to_concept_id LONG COMMENT 'Use this field to determine where the patient was discharged to after a visit. This concept is part of the visit domain and can indicate if a patient was transferred to another hospital or sent to a long-term care facility, for example. It is assumed that a person is discharged to home therefore there is not a standard concept id for "home". Use concept id = 0 when a person is discharged to home. ETL convention: If available, map the DISCHARGE_TO_SOURCE_VALUE to a Standard Concept in the Visit domain. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Visit&standardConcept=Standard&page=1&pageSize=15&query=). Foreign key to CONCEPT.concept_id.',
  preceding_visit_detail_id LONG COMMENT 'Use this field to find the visit detail that occurred for the person prior to the given visit detail record. There could be a few days or a few years in between. ETL convention: The PRECEDING_VISIT_DETAIL_ID can be used to link a visit immediately preceding the current Visit Detail. Note this is not symmetrical, and there is no such thing as a "following_visit_id". Foreign key to VISIT_DETAIL.visit_detail_id.',
  parent_visit_detail_id LONG COMMENT 'Use this field to find the visit detail that subsumes the given visit detail record. This is used in the case that a visit detail record needs to be nested beyond the VISIT_OCCURRENCE/VISIT_DETAIL relationship. ETL convention: If there are multiple nested levels to how Visits are represented in the source, the VISIT_DETAIL_PARENT_ID can be used to record this relationship. Foreign key to VISIT_DETAIL.visit_detail_id.',
  visit_occurrence_id LONG COMMENT 'Use this field to link the VISIT_DETAIL record to its VISIT_OCCURRENCE. ETL convention: Put the VISIT_OCCURRENCE_ID that subsumes the VISIT_DETAIL record here. Foreign key to VISIT_OCCURRENCE.visit_occurrence_id.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'The VISIT_DETAIL table is an optional table used to represents details of each record in the parent VISIT_OCCURRENCE table. A good example of this would be the movement between units in a hospital during an inpatient stay or claim lines associated with a one insurance claim. For every record in the VISIT_OCCURRENCE table there may be 0 or more records in the VISIT_DETAIL table with a 1:n relationship where n may be 0. The VISIT_DETAIL table is structurally very similar to VISIT_OCCURRENCE table and belongs to the visit domain. The configuration defining the Visit Detail is described by Concepts in the Visit Domain, which form a hierarchical structure. The Visit Detail record will have an associated to the Visit Occurrence record in two ways: <br> 1. The Visit Detail record will have the VISIT_OCCURRENCE_ID it is associated to 2. The VISIT_DETAIL_CONCEPT_ID will be a descendant of the VISIT_CONCEPT_ID for the Visit.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_detail',
  'omop.ohdsi.etl_conventions' = 'It is not mandatory that the VISIT_DETAIL table be filled in, but if you find that the logic to create VISIT_OCCURRENCE records includes the roll-up of multiple smaller records to create one picture of a Visit then it is a good idea to use VISIT_DETAIL. In EHR data, for example, a Person may be in the hospital but instead of one over-arching Visit their encounters are recorded as times they interacted with a health care provider. A Person in the hospital interacts with multiple providers multiple times a day so the encounters must be strung together using some heuristic (defined by the ETL) to identify the entire Visit. In this case the encounters would be considered Visit Details and the entire Visit would be the Visit Occurrence. In this example it is also possible to use the Vocabulary to distinguish Visit Details from a Visit Occurrence by setting the VISIT_CONCEPT_ID to [9201](https://athena.ohdsi.org/search-terms/terms/9201) and the VISIT_DETAIL_CONCEPT_IDs either to 9201 or its children to indicate where the patient was in the hospital at the time of care.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONDITION_OCCURRENCE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_occurrence)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONDITION_OCCURRENCE (
  condition_occurrence_id LONG NOT NULL COMMENT 'The unique key given to a condition record for a person. Refer to the ETL for how duplicate conditions during the same visit were handled. ETL convention: Each instance of a condition present in the source data should be assigned this unique key. In some cases, a person can have multiple records of the same condition within the same visit. It is valid to keep these duplicates and assign them individual, unique, CONDITION_OCCURRENCE_IDs, though it is up to the ETL how they should be handled.',
  person_id LONG COMMENT 'The PERSON_ID of the PERSON for whom the condition is recorded. Foreign key to PERSON.person_id.',
  condition_concept_id LONG COMMENT 'The CONDITION_CONCEPT_ID field is recommended for primary use in analyses, and must be used for network studies. This is the standard concept mapped from the source value which represents a condition ETL convention: The standard CONCEPT_ID that represents the CONDITION_SOURCE_VALUE. The concept id should be derived either from mapping from the source concept id or by picking the condition concept representing the most amount of detail you have. Only records whose source values map to concepts with a domain of "Condition" should go in this table. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Condition&standardConcept=Standard&page=1&pageSize=15&query=). Foreign key to CONCEPT.concept_id.',
  condition_start_date DATE COMMENT 'Use this date to determine the start date of the condition ETL convention: Most often data sources do not have the idea of a start date for a condition. Rather, if a source only has one date associated with a condition record it is acceptable to use that date for both the CONDITION_START_DATE and the CONDITION_END_DATE.',
  condition_start_datetime TIMESTAMP COMMENT 'ETL convention: If a source does not specify datetime the convention is to set to NULL.',
  condition_end_date DATE COMMENT 'Use this date to determine the end date of the condition ETL convention: Most often data sources do not have the idea of a start date for a condition. Rather, if a source only has one date associated with a condition record it is acceptable to use that date for both the CONDITION_START_DATE and the CONDITION_END_DATE.',
  condition_end_datetime TIMESTAMP COMMENT 'ETL convention: If a source does not specify datetime the convention is to set to NULL.',
  condition_type_concept_id LONG COMMENT 'This field can be used to determine the provenance of the Condition record, as in whether the condition was from an EHR system, insurance claim, registry, or other sources. ETL convention: Choose the CONDITION_TYPE_CONCEPT_ID that best represents the provenance of the record. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Type+Concept&standardConcept=Standard&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.',
  condition_status_concept_id LONG COMMENT 'This concept represents the point during the visit the diagnosis was given (admitting diagnosis, final diagnosis), whether the diagnosis was determined due to laboratory findings, if the diagnosis was exclusionary, or if it was a preliminary diagnosis, among others. ETL convention: Choose the Concept in the Condition Status domain that best represents the point during the visit when the diagnosis was given. These can include admitting diagnosis, principal diagnosis, and secondary diagnosis. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Condition+Status&standardConcept=Standard&page=1&pageSize=15&query=). Foreign key to CONCEPT.concept_id.',
  stop_reason STRING COMMENT 'The Stop Reason indicates why a Condition is no longer valid with respect to the purpose within the source data. Note that a Stop Reason does not necessarily imply that the condition is no longer occurring. ETL convention: This information is often not populated in source data and it is a valid etl choice to leave it blank if the information does not exist.',
  provider_id LONG COMMENT 'The provider associated with condition record, e.g. the provider who made the diagnosis or the provider who recorded the symptom. ETL convention: The ETL may need to make a choice as to which PROVIDER_ID to put here. Based on what is available this may or may not be different than the provider associated with the overall VISIT_OCCURRENCE record, for example the admitting vs attending physician on an EHR record. Foreign key to PROVIDER.provider_id.',
  visit_occurrence_id LONG COMMENT 'The visit during which the condition occurred. ETL convention: Depending on the structure of the source data, this may have to be determined based on dates. If a CONDITION_START_DATE occurs within the start and end date of a Visit it is a valid ETL choice to choose the VISIT_OCCURRENCE_ID from the Visit that subsumes it, even if not explicitly stated in the data. While not required, an attempt should be made to locate the VISIT_OCCURRENCE_ID of the CONDITION_OCCURRENCE record. Foreign key to VISIT_OCCURRENCE.visit_occurrence_id.',
  visit_detail_id LONG COMMENT 'The VISIT_DETAIL record during which the condition occurred. For example, if the person was in the ICU at the time of the diagnosis the VISIT_OCCURRENCE record would reflect the overall hospital stay and the VISIT_DETAIL record would reflect the ICU stay during the hospital visit. ETL convention: Same rules apply as for the VISIT_OCCURRENCE_ID. Foreign key to VISIT_DETAIL.visit_detail_id.',
  condition_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the condition that occurred. For example, this could be an ICD10 or Read code. ETL convention: This code is mapped to a Standard Condition Concept in the Standardized Vocabularies and the original code is stored here for reference.',
  condition_source_concept_id LONG COMMENT 'This is the concept representing the condition source value and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Condition necessary for a given analytic use case. Consider using CONDITION_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network. ETL convention: If the CONDITION_SOURCE_VALUE is coded in the source data using an OMOP supported vocabulary put the concept id representing the source value here. Foreign key to CONCEPT.concept_id.',
  condition_status_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the condition status. ETL convention: This information may be called something different in the source data but the field is meant to contain a value indicating when and how a diagnosis was given to a patient. This source value is mapped to a standard concept which is stored in the CONDITION_STATUS_CONCEPT_ID field.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'This table contains records of Events of a Person suggesting the presence of a disease or medical condition stated as a diagnosis, a sign, or a symptom, which is either observed by a Provider or reported by the patient. Conditions are defined by Concepts from the Condition domain, which form a complex hierarchy. As a result, the same Person with the same disease may have multiple Condition records, which belong to the same hierarchical family. Most Condition records are mapped from diagnostic codes, but recorded signs, symptoms and summary descriptions also contribute to this table. Rule out diagnoses should not be recorded in this table, but in reality their negating nature is not always captured in the source data, and other precautions must be taken when when identifying Persons who should suffer from the recorded Condition. Record all conditions as they exist in the source data. Any decisions about diagnosis/phenotype definitions would be done through cohort specifications. Thes...'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_occurrence',
  'omop.ohdsi.etl_conventions' = 'Source codes and source text fields mapped to Standard Concepts of the Condition Domain have to be recorded here.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DRUG_EXPOSURE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_exposure)

-- COMMAND ----------

CREATE OR REPLACE TABLE DRUG_EXPOSURE (
  drug_exposure_id LONG NOT NULL COMMENT 'The unique key given to records of drug dispensings or administrations for a person. Refer to the ETL for how duplicate drugs during the same visit were handled. ETL convention: Each instance of a drug dispensing or administration present in the source data should be assigned this unique key. In some cases, a person can have multiple records of the same drug within the same visit. It is valid to keep these duplicates and assign them individual, unique, DRUG_EXPOSURE_IDs, though it is up to the ETL how they should be handled.',
  person_id LONG COMMENT 'The PERSON_ID of the PERSON for whom the drug dispensing or administration is recorded. This may be a system generated code. Foreign key to PERSON.person_id.',
  drug_concept_id LONG COMMENT 'The DRUG_CONCEPT_ID field is recommended for primary use in analyses, and must be used for network studies. This is the standard concept mapped from the source concept id which represents a drug product or molecule otherwise introduced to the body. The drug concepts can have a varying degree of information about drug strength and dose. This information is relevant in the context of quantity and administration information in the subsequent fields plus strength information from the DRUG_STRENGTH table, provided as part of the standard vocabulary download. ETL convention: The standard CONCEPT_ID that represents the DRUG_SOURCE_VALUE. The concept id should be derived either from mapping from the source concept id or by picking the drug concept representing the most amount of detail you have. Records whose source values map to standard concepts with a domain of Drug should go in this table. When the Drug Source Value of the code cannot be translated into Standard Drug Concept IDs, a Drug...',
  drug_exposure_start_date DATE COMMENT 'Use this date to determine the start date of the drug record. ETL convention: Valid entries include a start date of a prescription, the date a prescription was filled, or the date on which a Drug administration was recorded. It is a valid ETL choice to use the date the drug was ordered as the DRUG_EXPOSURE_START_DATE.',
  drug_exposure_start_datetime TIMESTAMP COMMENT 'ETL convention: This is not required. If a source does not specify datetime the convention is to set to NULL.',
  drug_exposure_end_date DATE COMMENT 'The DRUG_EXPOSURE_END_DATE denotes the day the drug exposure ended for the patient. ETL convention: If this information is not explicitly available in the data, infer the end date from start date and duration.<br>For detailed conventions for how to populate this field, please see the [THEMIS repository](https://ohdsi.github.io/Themis/tag_drug_exposure.html).',
  drug_exposure_end_datetime TIMESTAMP COMMENT 'ETL convention: This is not required. If a source does not specify datetime the convention is to set to NULL.',
  verbatim_end_date DATE COMMENT 'This is the end date of the drug exposure as it appears in the source data, if it is given ETL convention: Put the end date or discontinuation date as it appears from the source data or leave blank if unavailable.',
  drug_type_concept_id LONG COMMENT 'You can use the TYPE_CONCEPT_ID to delineate between prescriptions written vs. prescriptions dispensed vs. medication history vs. patient-reported exposure, etc. ETL convention: Choose the drug_type_concept_id that best represents the provenance of the record, for example whether it came from a record of a prescription written or physician administered drug. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Type+Concept&standardConcept=Standard&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.',
  stop_reason STRING COMMENT 'The reason a person stopped a medication as it is represented in the source. Reasons include regimen completed, changed, removed, etc. This field will be retired in v6.0. ETL convention: This information is often not populated in source data and it is a valid etl choice to leave it blank if the information does not exist.',
  refills LONG COMMENT 'This is only filled in when the record is coming from a prescription written this field is meant to represent intended refills at time of the prescription.',
  quantity DOUBLE COMMENT 'ETL convention: To find the dose form of a drug the RELATIONSHIP table can be used where the relationship_id is \'Has dose form\'. If liquid, quantity stands for the total amount dispensed or ordered of ingredient in the units given by the drug_strength table. If the unit from the source data does not align with the unit in the DRUG_STRENGTH table the quantity should be converted to the correct unit given in DRUG_STRENGTH. For clinical drugs with fixed dose forms (tablets etc.) the quantity is the number of units/tablets/capsules prescribed or dispensed (can be partial, but then only 1/2 or 1/3, not 0.01). Clinical drugs with divisible dose forms (injections) the quantity is the amount of ingredient the patient got. For example, if the injection is 2mg/mL but the patient got 80mL then quantity is reported as 160. Quantified clinical drugs with divisible dose forms (prefilled syringes), the quantity is the amount of ingredient similar to clinical drugs. Please see [how to calculate dru...',
  days_supply LONG COMMENT 'ETL convention: The number of days of supply of the medication as recorded in the original prescription or dispensing record. Days supply can differ from actual drug duration (i.e. prescribed days supply vs actual exposure).","The field should be left empty if the source data does not contain a verbatim days_supply, and should not be calculated from other fields.<br><br>Negative values are not allowed. If the source has negative days supply the record should be dropped as it is unknown if the patient actually took the drug. Several actions are possible: 1) record is not trustworthy and we remove the record entirely. 2) we trust the record and leave days_supply empty or 3) record needs to be combined with other record (e.g. reversal of prescription). High values (>365 days) should be investigated. If considered an error in the source data (e.g. typo), the value needs to be excluded to prevent creation of unrealistic long eras.',
  sig STRING COMMENT 'This is the verbatim instruction for the drug as written by the provider. ETL convention: Put the written out instructions for the drug as it is verbatim in the source, if available.',
  route_concept_id LONG COMMENT 'ETL convention: The standard CONCEPT_ID that the ROUTE_SOURCE_VALUE maps to in the route domain. This is meant to represent the route of administration of the drug. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Route&standardConcept=Standard&page=1&pageSize=15&query=) Foreign key to CONCEPT.concept_id.',
  lot_number STRING COMMENT 'An identifier assigned to a particular quantity or lot of drug product from the manufacturer.',
  provider_id LONG COMMENT 'The Provider associated with drug record, e.g. the provider who wrote the prescription or the provider who administered the drug. ETL convention: The ETL may need to make a choice as to which PROVIDER_ID to put here. Based on what is available this may or may not be different than the provider associated with the overall VISIT_OCCURRENCE record, for example the ordering vs administering physician on an EHR record. Foreign key to PROVIDER.provider_id.',
  visit_occurrence_id LONG COMMENT 'The Visit during which the drug was prescribed, administered or dispensed. ETL convention: To populate this field drug exposures must be explicitly initiated in the visit. Foreign key to VISIT_OCCURRENCE.visit_occurrence_id.',
  visit_detail_id LONG COMMENT 'The VISIT_DETAIL record during which the drug exposure occurred. For example, if the person was in the ICU at the time of the drug administration the VISIT_OCCURRENCE record would reflect the overall hospital stay and the VISIT_DETAIL record would reflect the ICU stay during the hospital visit. ETL convention: Same rules apply as for the VISIT_OCCURRENCE_ID. Foreign key to VISIT_DETAIL.visit_detail_id.',
  drug_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the drug exposure that occurred. For example, this could be an NDC or Gemscript code. ETL convention: This code is mapped to a Standard Drug Concept in the Standardized Vocabularies and the original code is stored here for reference.',
  drug_source_concept_id LONG COMMENT 'This is the concept representing the drug source value and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Drug necessary for a given analytic use case. Consider using DRUG_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network. ETL convention: If the DRUG_SOURCE_VALUE is coded in the source data using an OMOP supported vocabulary put the concept id representing the source value here. Foreign key to CONCEPT.concept_id.',
  route_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the drug route. ETL convention: This information may be called something different in the source data but the field is meant to contain a value indicating when and how a drug was given to a patient. This source value is mapped to a standard concept which is stored in the ROUTE_CONCEPT_ID field.',
  dose_unit_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the dose unit of the drug given. ETL convention: This information may be called something different in the source data but the field is meant to contain a value indicating the unit of dosage of drug given to the patient. **This is an older column and will be deprecated in an upcoming version.**'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'This table captures records about the exposure to a Drug ingested or otherwise introduced into the body. A Drug is a biochemical substance formulated in such a way that when administered to a Person it will exert a certain biochemical effect on the metabolism. Drugs include prescription and over-the-counter medicines, vaccines, and large-molecule biologic therapies. Radiological devices ingested or applied locally do not count as Drugs. The purpose of records in this table is to indicate an exposure to a certain drug as best as possible. In this context a drug is defined as an active ingredient. Drug Exposures are defined by Concepts from the Drug domain, which form a complex hierarchy. As a result, one DRUG_SOURCE_CONCEPT_ID may map to multiple standard concept ids if it is a combination product. Records in this table represent prescriptions written, prescriptions dispensed, and drugs administered by a provider to name a few. The DRUG_TYPE_CONCEPT_ID can be used to find and filter...'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_exposure',
  'omop.ohdsi.etl_conventions' = 'Information about quantity and dose is provided in a variety of different ways and it is important for the ETL to provide as much information as possible from the data. Depending on the provenance of the data fields may be captured differently i.e. quantity for drugs administered may have a separate meaning from quantity for prescriptions dispensed. If a patient has multiple records on the same day for the same drug or procedures the ETL should not de-dupe them unless there is probable reason to believe the item is a true data duplicate. Take note on how to handle refills for prescriptions written.<br><br>For detailed conventions on how to populate this table, please refer to the [THEMIS repository](https://ohdsi.github.io/Themis/drug_exposure.html).'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### PROCEDURE_OCCURRENCE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#procedure_occurrence)

-- COMMAND ----------

CREATE OR REPLACE TABLE PROCEDURE_OCCURRENCE (
  procedure_occurrence_id LONG NOT NULL COMMENT 'The unique key given to a procedure record for a person. Refer to the ETL for how duplicate procedures during the same visit were handled. ETL convention: Each instance of a procedure occurrence in the source data should be assigned this unique key. In some cases, a person can have multiple records of the same procedure within the same visit. It is valid to keep these duplicates and assign them individual, unique, PROCEDURE_OCCURRENCE_IDs, though it is up to the ETL how they should be handled.',
  person_id LONG COMMENT 'The PERSON_ID of the PERSON for whom the procedure is recorded. This may be a system generated code. Foreign key to PERSON.person_id.',
  procedure_concept_id LONG COMMENT 'The PROCEDURE_CONCEPT_ID field is recommended for primary use in analyses, and must be used for network studies. This is the standard concept mapped from the source value which represents a procedure ETL convention: The standard CONCEPT_ID that represents the PROCEDURE_SOURCE_VALUE. The concept id should be derived either from mapping from the source concept id or by picking the procedure concept representing the most amount of detail you have. Only records whose source values map to standard concepts with a domain of "Procedure" should go in this table. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Procedure&standardConcept=Standard&page=1&pageSize=15&query=). Foreign key to CONCEPT.concept_id.',
  procedure_date DATE COMMENT 'Use this date to determine the date the procedure started. ETL convention: This is meant to be the **start date** of the procedure. It will be renamed in a future version to **PROCEDURE_START_DATE**.',
  procedure_datetime TIMESTAMP COMMENT 'ETL convention: If the procedure has a start time in the native date, use this field to house that information. This will be renamed in a future version to **PROCEDURE_START_DATETIME**.',
  procedure_end_date DATE COMMENT 'Use this field to house the date that the procedure ended. ETL convention: This is meant to be the end date of the procedure. It is not required and for most cases will be the same as the PROCEDURE_START_DATE.',
  procedure_end_datetime TIMESTAMP COMMENT 'Use this field to house the datetime that the procedure ended. ETL convention: This is meant to house the end datetime of the procedure and will most often be used in conjunction with the procedure_start_datetime to determine the length of the procedure.',
  procedure_type_concept_id LONG COMMENT 'This field can be used to determine the provenance of the Procedure record, as in whether the procedure was from an EHR system, insurance claim, registry, or other sources. ETL convention: Choose the PROCEDURE_TYPE_CONCEPT_ID that best represents the provenance of the record, for example whether it came from an EHR record or billing claim. If a procedure is recorded as an EHR encounter, the PROCEDURE_TYPE_CONCEPT would be \'EHR encounter record\'. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Type+Concept&standardConcept=Standard&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.',
  modifier_concept_id LONG COMMENT 'The modifiers are intended to give additional information about the procedure but as of now the vocabulary is under review. ETL convention: It is up to the ETL to choose how to map modifiers if they exist in source data. These concepts are typically distinguished by \'Modifier\' concept classes (e.g., \'CPT4 Modifier\' as part of the \'CPT4\' vocabulary). If there is more than one modifier on a record, one should be chosen that pertains to the procedure rather than provider. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?conceptClass=CPT4+Modifier&conceptClass=HCPCS+Modifier&vocabulary=CPT4&vocabulary=HCPCS&standardConcept=Standard&page=1&pageSize=15&query=). Foreign key to CONCEPT.concept_id.',
  quantity LONG COMMENT 'If the quantity value is omitted, a single procedure is assumed. ETL convention: If a Procedure has a quantity of \'0\' in the source, this should default to \'1\' in the ETL. If there is a record in the source it can be assumed the exposure occurred at least once',
  provider_id LONG COMMENT 'The provider associated with the procedure record, e.g. the provider who performed the Procedure. ETL convention: The ETL may need to make a choice as to which PROVIDER_ID to put here. Based on what is available this may or may not be different than the provider associated with the overall VISIT_OCCURRENCE record, for example the admitting vs attending physician on an EHR record. Foreign key to PROVIDER.provider_id.',
  visit_occurrence_id LONG COMMENT 'The visit during which the procedure occurred. ETL convention: Depending on the structure of the source data, this may have to be determined based on dates. If a PROCEDURE_DATE occurs within the start and end date of a Visit it is a valid ETL choice to choose the VISIT_OCCURRENCE_ID from the Visit that subsumes it, even if not explicitly stated in the data. While not required, an attempt should be made to locate the VISIT_OCCURRENCE_ID of the PROCEDURE_OCCURRENCE record. Foreign key to VISIT_OCCURRENCE.visit_occurrence_id.',
  visit_detail_id LONG COMMENT 'The VISIT_DETAIL record during which the Procedure occurred. For example, if the Person was in the ICU at the time of the Procedure the VISIT_OCCURRENCE record would reflect the overall hospital stay and the VISIT_DETAIL record would reflect the ICU stay during the hospital visit. ETL convention: Same rules apply as for the VISIT_OCCURRENCE_ID. Foreign key to VISIT_DETAIL.visit_detail_id.',
  procedure_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the procedure that occurred. For example, this could be an CPT4 or OPCS4 code. ETL convention: Use this value to look up the source concept id and then map the source concept id to a standard concept id.',
  procedure_source_concept_id LONG COMMENT 'This is the concept representing the procedure source value and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Procedure necessary for a given analytic use case. Consider using PROCEDURE_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network. ETL convention: If the PROCEDURE_SOURCE_VALUE is coded in the source data using an OMOP supported vocabulary put the concept id representing the source value here. Foreign key to CONCEPT.concept_id.',
  modifier_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the modifier code for the procedure that occurred. ETL convention: The value stored here is mapped to a MODIFIER_CONCEPT_ID.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'This table contains records of activities or processes ordered by, or carried out by, a healthcare provider on the patient with a diagnostic or therapeutic purpose. Lab tests are not a procedure, if something is observed with an expected resulting amount and unit then it should be a measurement. Phlebotomy is a procedure but so trivial that it tends to be rarely captured. It can be assumed that there is a phlebotomy procedure associated with many lab tests, therefore it is unnecessary to add them as separate procedures.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#procedure_occurrence',
  'omop.ohdsi.etl_conventions' = 'When dealing with duplicate records, the ETL must determine whether to sum them up into one record or keep them separate. Things to consider are: - Same Procedure - Same procedure_datetime - Same Visit Occurrence or Visit Detail - Same Provider - Same Modifier for Procedures. Source codes and source text fields mapped to Standard Concepts of the Procedure Domain have to be recorded here.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DEVICE_EXPOSURE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#device_exposure)

-- COMMAND ----------

CREATE OR REPLACE TABLE DEVICE_EXPOSURE (
  device_exposure_id LONG NOT NULL COMMENT 'The unique key given to records a person\'s exposure to a foreign physical object or instrument. ETL convention: Each instance of an exposure to a foreign object or device present in the source data should be assigned this unique key.',
  person_id LONG COMMENT 'Foreign key to PERSON.person_id.',
  device_concept_id LONG COMMENT 'The DEVICE_CONCEPT_ID field is recommended for primary use in analyses, and must be used for network studies. This is the standard concept mapped from the source concept id which represents a foreign object or instrument the person was exposed to. ETL convention: The standard CONCEPT_ID that represents the DEVICE_SOURCE_VALUE. The concept id should be derived either from mapping from the source concept id or by picking the device concept representing the most amount of detail you have. [Accepted concepts](https://athena.ohdsi.org/search-terms/terms?domain=Device%2FDrug&domain=Device&domain=Device%2FProcedure&page=1&pageSize=15&query=) Foreign key to CONCEPT.concept_id.',
  device_exposure_start_date DATE COMMENT 'Use this date to determine the start date of the device record. ETL convention: Valid entries include a start date of a procedure to implant a device, the date of a prescription for a device, or the date of device administration.',
  device_exposure_start_datetime TIMESTAMP,
  device_exposure_end_date DATE COMMENT 'The DEVICE_EXPOSURE_END_DATE denotes the day the device exposure ended for the patient, if given. ETL convention: Put the end date or discontinuation date as it appears from the source data or leave blank if unavailable.',
  device_exposure_end_datetime TIMESTAMP,
  device_type_concept_id LONG COMMENT 'You can use the TYPE_CONCEPT_ID to denote the provenance of the record, as in whether the record is from administrative claims or EHR. ETL convention: Choose the device_type_concept_id that best represents the provenance of the record. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Type+Concept&standardConcept=Standard&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.',
  unique_device_id STRING COMMENT 'This is the Unique Device Identification (UDI-DI) number for devices regulated by the FDA, if given. ETL convention: For medical devices that are regulated by the FDA, a Unique Device Identification (UDI) is provided if available in the data source and is recorded in the UNIQUE_DEVICE_ID field.',
  production_id STRING COMMENT 'This is the Production Identifier (UDI-PI) portion of the Unique Device Identification.',
  quantity LONG COMMENT 'ETL convention: If there is a record of device exposure in the source but no quantity value, then set to 1.',
  provider_id LONG COMMENT 'The Provider associated with device record, e.g. the provider who wrote the prescription or the provider who implanted the device. ETL convention: The ETL may need to make a choice as to which PROVIDER_ID to put here. Based on what is available this may or may not be different than the provider associated with the overall VISIT_OCCURRENCE record. Foreign key to PROVIDER.provider_id.',
  visit_occurrence_id LONG COMMENT 'The Visit during which the device was prescribed or given. ETL convention: To populate this field device exposures must be explicitly initiated in the visit. Foreign key to VISIT_OCCURRENCE.visit_occurrence_id.',
  visit_detail_id LONG COMMENT 'The Visit Detail during which the device was prescribed or given. ETL convention: To populate this field device exposures must be explicitly initiated in the visit detail record. Foreign key to VISIT_DETAIL.visit_detail_id.',
  device_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the device exposure that occurred. For example, this could be an NDC or Gemscript code. ETL convention: This code is mapped to a Standard Device Concept in the Standardized Vocabularies and the original code is stored here for reference.',
  device_source_concept_id LONG COMMENT 'This is the concept representing the device source value and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Device necessary for a given analytic use case. Consider using DEVICE_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network. ETL convention: If the DEVICE_SOURCE_VALUE is coded in the source data using an OMOP supported vocabulary put the concept id representing the source value here. Foreign key to CONCEPT.concept_id.',
  unit_concept_id LONG COMMENT 'UNIT_SOURCE_VALUES should be mapped to a Standard Concept in the Unit domain that best represents the unit as given in the source data. ETL convention: There is no standardization requirement for units associated with DEVICE_CONCEPT_IDs, however, it is the responsibility of the ETL to choose the most plausible unit. If the source unit is NULL (applicable to cases when there\'s no numerical value or when it doesn\'t require a unit), keep unit_concept_id NULL as well. If there\'s no mapping of a source unit, populate unit_concept_id with 0. Foreign key to CONCEPT.concept_id.',
  unit_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the unit of the Device. For example, blood transfusions are considered devices and can be given in mL quantities. ETL convention: This code is mapped to a Standard Unit Concept in the Standardized Vocabularies and the original code is stored here for reference. Using the blood transfusion example, blood transfusion is represented by the DEVICE_CONCEPT_ID and the unit (mL) would be housed in the UNIT_SOURCE_VALUE and mapped to a standard concept in the unit domain.',
  unit_source_concept_id LONG COMMENT 'This is the concept representing the UNIT_SOURCE_VALUE and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Unit necessary for a given analytic use case. Consider using UNIT_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network. ETL convention: If the UNIT_SOURCE_VALUE is coded in the source data using an OMOP supported vocabulary put the concept id representing the source value here. Foreign key to CONCEPT.concept_id.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'The Device domain captures information about a person\'s exposure to a foreign physical object or instrument which is used for diagnostic or therapeutic purposes through a mechanism beyond chemical action. Devices include implantable objects (e.g. pacemakers, stents, artificial joints), medical equipment and supplies (e.g. bandages, crutches, syringes), other instruments used in medical procedures (e.g. sutures, defibrillators) and material used in clinical care (e.g. adhesives, body material, dental material, surgical material). The distinction between Devices or supplies and Procedures are sometimes blurry, but the former are physical objects while the latter are actions, often to apply a Device or supply.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#device_exposure',
  'omop.ohdsi.etl_conventions' = 'Source codes and source text fields mapped to Standard Concepts of the Device Domain have to be recorded here.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### MEASUREMENT
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#measurement)

-- COMMAND ----------

CREATE OR REPLACE TABLE MEASUREMENT (
  measurement_id LONG NOT NULL COMMENT 'The unique key given to a Measurement record for a Person. Refer to the ETL for how duplicate Measurements during the same Visit were handled. ETL convention: Each instance of a measurement present in the source data should be assigned this unique key. In some cases, a person can have multiple records of the same measurement within the same visit. It is valid to keep these duplicates and assign them individual, unique, MEASUREMENT_IDs, though it is up to the ETL how they should be handled.',
  person_id LONG COMMENT 'The PERSON_ID of the Person for whom the Measurement is recorded. This may be a system generated code. Foreign key to PERSON.person_id.',
  measurement_concept_id LONG COMMENT 'The MEASUREMENT_CONCEPT_ID field is recommended for primary use in analyses, and must be used for network studies. This is the standard concept mapped from the source value which represents a measurement. ETL convention: The standard CONCEPT_ID that represents the MEASUREMENT_SOURCE_VALUE. The concept id should be derived either from mapping from the source concept id or by picking the measurement concept representing the most amount of detail you have. Only records whose source values map to concepts with a domain of Measurement should go in this table. Foreign key to CONCEPT.concept_id.',
  measurement_date DATE COMMENT 'Use this date to determine the date of the measurement. ETL convention: If there are multiple dates in the source data associated with a record such as order_date, draw_date, and result_date, choose the one that is closest to the date the sample was drawn from the patient.',
  measurement_datetime TIMESTAMP COMMENT 'ETL convention: This is not required. If a source does not specify datetime the convention is to set to NULL.',
  measurement_time STRING COMMENT 'ETL convention: This is present for backwards compatibility and will be deprecated in an upcoming version.',
  measurement_type_concept_id LONG COMMENT 'This field can be used to determine the provenance of the Measurement record, as in whether the measurement was from an EHR system, insurance claim, registry, or other sources. ETL convention: Choose the MEASUREMENT_TYPE_CONCEPT_ID that best represents the provenance of the record, for example whether it came from an EHR record or billing claim. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Type+Concept&standardConcept=Standard&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.',
  operator_concept_id LONG COMMENT 'The meaning of Concept [4172703](https://athena.ohdsi.org/search-terms/terms/4172703) for \'=\' is identical to omission of a OPERATOR_CONCEPT_ID value. Since the use of this field is rare, it\'s important when devising analyses to not to forget testing for the content of this field for values different from =. ETL convention: Operators are <, <=, =, >=, > and these concepts belong to the \'Meas Value Operator\' domain. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Meas+Value+Operator&standardConcept=Standard&page=1&pageSize=15&query=). The operator_concept_id explicitly refers to the value of the measurement. Leave it NULL if there\'s an exact numeric value given (instead of putting \'=\') or there\'s no numeric value at all. Foreign key to CONCEPT.concept_id.',
  value_as_number DOUBLE COMMENT 'This is the numerical value of the Result of the Measurement, if available. Note that measurements such as blood pressures will be split into their component parts i.e. one record for systolic, one record for diastolic. ETL convention: [Convention for negative values](https://ohdsi.github.io/Themis/negative_value_as_number.html)',
  value_as_concept_id LONG COMMENT 'If the raw data gives a categorial result for measurements those values are captured and mapped to standard concepts. This can be done manually or using the "Maps to value" relationship in the vocabulary. ETL convention: If there is no categorial result in the source data, set VALUE_AS_CONCEPT_ID to NULL, if there is a categorial result in a source data but without mapping, set VALUE_AS_CONCEPT_ID to 0, else map to a CONCEPT_ID. These are also mapped using the "Maps to value" relationship in the vocabulary. Foreign key to CONCEPT.concept_id.',
  unit_concept_id LONG COMMENT 'At present, there isn\'t a prescribed unit for individual measurements, such as Hemoglobin A1C, meaning it\'s not obligatory to express these measurements as a percentage. UNIT_SOURCE_VALUES should be linked to a Standard Concept within the Unit domain that most accurately reflects the unit provided in the source data. ETL convention: If the source data does not include units, set UNIT_CONCEPT_ID to NULL. If units are provided but not mapped, set UNIT_CONCEPT_ID to 0. Otherwise, map the units to a CONCEPT_ID. Remember that units are case-sensitive in vocabulary. Foreign key to CONCEPT.concept_id.',
  range_low DOUBLE COMMENT 'Ranges have the same unit as the VALUE_AS_NUMBER. These ranges are provided by the source and should remain NULL if not given. ETL convention: If reference ranges for upper and lower limit of normal as provided (typically by a laboratory) these are stored in the RANGE_HIGH and RANGE_LOW fields. This should be set to NULL if not provided.',
  range_high DOUBLE COMMENT 'Ranges have the same unit as the VALUE_AS_NUMBER. These ranges are provided by the source and should remain NULL if not given. ETL convention: If reference ranges for upper and lower limit of normal as provided (typically by a laboratory) these are stored in the RANGE_HIGH and RANGE_LOW fields. This should be set to NULL if not provided.',
  provider_id LONG COMMENT 'The provider associated with measurement record, e.g. the provider who ordered the test or the provider who recorded the result. ETL convention: The ETL may need to make a choice as to which PROVIDER_ID to put here. Based on what is available this may or may not be different than the provider associated with the overall VISIT_OCCURRENCE record. For example the admitting vs attending physician on an EHR record. Foreign key to PROVIDER.provider_id.',
  visit_occurrence_id LONG COMMENT 'The visit during which the Measurement occurred. ETL convention: Depending on the structure of the source data, this may have to be determined based on dates. If a MEASUREMENT_DATE occurs within the start and end date of a Visit it is a valid ETL choice to choose the VISIT_OCCURRENCE_ID from the visit that subsumes it, even if not explicitly stated in the data. While not required, an attempt should be made to locate the VISIT_OCCURRENCE_ID of the measurement record. If a measurement is related to a visit explicitly in the source data, it is possible that the result date of the Measurement falls outside of the bounds of the Visit dates. Foreign key to VISIT_OCCURRENCE.visit_occurrence_id.',
  visit_detail_id LONG COMMENT 'The VISIT_DETAIL record during which the Measurement occurred. For example, if the Person was in the ICU at the time the VISIT_OCCURRENCE record would reflect the overall hospital stay and the VISIT_DETAIL record would reflect the ICU stay during the hospital visit. ETL convention: Same rules apply as for the VISIT_OCCURRENCE_ID. Foreign key to VISIT_DETAIL.visit_detail_id.',
  measurement_source_value STRING COMMENT 'This field contains the exact value from the source data that represents the measurement that occurred. ETL convention: This value corresponds to a standardized CONCEPT_ID found in MEASUREMENT_CONCEPT_ID and in the \'Measurement\' domain within the Standardized Vocabularies. The original code is retained here for reference purposes.',
  measurement_source_concept_id LONG COMMENT 'This is the concept representing the MEASUREMENT_SOURCE_VALUE and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Measurement necessary for a given analytic use case. Consider using MEASUREMENT_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network. ETL convention: If the MEASUREMENT_SOURCE_VALUE is coded in the source data using a vocabulary supported by OMOP Standardized Vocabularies, insert the CONCEPT_ID representing the source value here. Foreign key to CONCEPT.concept_id.',
  unit_source_value STRING COMMENT 'This field contains the exact value from the source data that represents the unit of measurement used. ETL convention: This value corresponds to a standardized CONCEPT_ID found in UNIT_CONCEPT_ID and in the \'Unit\' domain within the Standardized Vocabularies. The original code is retained here for reference purposes.',
  unit_source_concept_id LONG COMMENT '"This is the concept representing the UNIT_SOURCE_VALUE and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Measurement necessary for a given analytic use case. Consider using UNIT_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network." ETL convention: If the UNIT_SOURCE_VALUE is coded in the source data using an OMOP supported vocabulary put the concept id representing the source value here. Foreign key to CONCEPT.concept_id.',
  value_source_value STRING COMMENT 'This field houses the verbatim result value of the Measurement from the source data . ETL convention: If both a continuous and categorical result are given in the source data such that both VALUE_AS_NUMBER and VALUE_AS_CONCEPT_ID are both included, store the verbatim value that was mapped to VALUE_AS_CONCEPT_ID here.',
  measurement_event_id LONG COMMENT 'If the Measurement record is related to another record in the database, this field is the primary key of the linked record. ETL convention: Put the primary key of the linked record, if applicable, here.',
  meas_event_field_concept_id LONG COMMENT 'If the Measurement record is related to another record in the database, this field is the CONCEPT_ID that identifies which table the primary key of the linked record came from. ETL convention: Put the CONCEPT_ID that identifies which table and field the MEASUREMENT_EVENT_ID came from. Foreign key to CONCEPT.concept_id.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'The MEASUREMENT table contains records of Measurements, i.e. structured values (numerical or categorical) obtained through systematic and standardized examination or testing of a Person or Person\'s sample. The MEASUREMENT table contains both orders and results of such Measurements as laboratory tests, vital signs, quantitative findings from pathology reports, etc. Measurements are stored as attribute value pairs, with the attribute as the Measurement Concept and the value representing the result. The value can be a Concept (stored in VALUE_AS_CONCEPT), or a numerical value (VALUE_AS_NUMBER) with a Unit (UNIT_CONCEPT_ID). The Procedure for obtaining the sample is housed in the PROCEDURE_OCCURRENCE table, though it is unnecessary to create a PROCEDURE_OCCURRENCE record for each measurement if one does not exist in the source data. Measurements differ from Observations in that they require a standardized test or some other activity to generate a quantitative or qualitative result. If t...'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#measurement',
  'omop.ohdsi.etl_conventions' = 'Only records where the source value maps to a Concept in the measurement domain should be included in this table. Even though each Measurement always has a result, the fields VALUE_AS_NUMBER and VALUE_AS_CONCEPT_ID are not mandatory as often the result is not given in the source data. When the result is not known, the Measurement record represents just the fact that the corresponding Measurement was carried out, which in itself is already useful information for some use cases. For some Measurement Concepts, the result is included in the test. For example, ICD10 CONCEPT_ID [45548980](https://athena.ohdsi.org/search-terms/terms/45548980) \'Abnormal level of unspecified serum enzyme\' indicates a Measurement and the result (abnormal). In those situations, the CONCEPT_RELATIONSHIP table in addition to the \'Maps to\' record contains a second record with the relationship_id set to \'Maps to value\'. In this example, the \'Maps to\' relationship directs to [4046263](https://athena.ohdsi.org/search-terms/terms/4046263) \'Enzyme measurement\' as well as a \'Maps to value\' record to [4135493](https://athena.ohdsi.org/search-terms/terms/4135493) \'Abnormal\'.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### OBSERVATION
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#observation)

-- COMMAND ----------

CREATE OR REPLACE TABLE OBSERVATION (
  observation_id LONG NOT NULL COMMENT 'The unique key given to an Observation record for a Person. Refer to the ETL for how duplicate Observations during the same Visit were handled. ETL convention: Each instance of an observation present in the source data should be assigned this unique key.',
  person_id LONG COMMENT 'The PERSON_ID of the Person for whom the Observation is recorded. This may be a system generated code. Foreign key to PERSON.person_id.',
  observation_concept_id LONG COMMENT 'The OBSERVATION_CONCEPT_ID field is recommended for primary use in analyses, and must be used for network studies. ETL convention: The standard CONCEPT_ID that represents the OBSERVATION_SOURCE_VALUE. The concept id should be derived either from mapping from the source concept id or by picking the concept representing the most amount of detail you have. There is no specified domain that the Concepts in this table must adhere to. The only rule is that records with Concepts in the Condition, Procedure, Drug, Measurement, or Device domains MUST go to the corresponding table. Foreign key to CONCEPT.concept_id.',
  observation_date DATE COMMENT 'The date of when the Observation was obtained. Depending on what the Observation represents this could be the date of a lab test, the date of a survey, or the date a patient\'s family history was taken. ETL convention: For some observations the ETL may need to make a choice as to which date to choose.',
  observation_datetime TIMESTAMP COMMENT 'ETL convention: If no time is given set to NULL.',
  observation_type_concept_id LONG COMMENT 'This field can be used to determine the provenance of the Observation record, as in whether the measurement was from an EHR system, insurance claim, registry, or other sources. ETL convention: Choose the OBSERVATION_TYPE_CONCEPT_ID that best represents the provenance of the record, for example whether it came from an EHR record or billing claim. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Type+Concept&standardConcept=Standard&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.',
  value_as_number DOUBLE COMMENT 'This is the numerical value of the Result of the Observation, if applicable and available. It is not expected that all Observations will have numeric results, rather, this field is here to house values should they exist.',
  value_as_string STRING COMMENT 'This is the categorical value of the Result of the Observation, if applicable and available.',
  value_as_concept_id LONG COMMENT 'It is possible that some records destined for the Observation table have two clinical ideas represented in one source code. This is common with ICD10 codes that describe a family history of some Condition, for example. In OMOP the Vocabulary breaks these two clinical ideas into two codes; one becomes the OBSERVATION_CONCEPT_ID and the other becomes the VALUE_AS_CONCEPT_ID. It is important when using the Observation table to keep this possibility in mind and to examine the VALUE_AS_CONCEPT_ID field for relevant information. ETL convention: Note that the value of VALUE_AS_CONCEPT_ID may be provided through mapping from a source Concept which contains the content of the Observation. In those situations, the CONCEPT_RELATIONSHIP table in addition to the \'Maps to\' record contains a second record with the relationship_id set to \'Maps to value\'. For example, ICD10 [Z82.4](https://athena.ohdsi.org/search-terms/terms/45581076) \'Family history of ischaemic heart disease and other diseases of...',
  qualifier_concept_id LONG COMMENT 'This field contains all attributes specifying the clinical fact further, such as as degrees, severities, drug-drug interaction alerts etc. ETL convention: Use your best judgement as to what Concepts to use here and if they are necessary to accurately represent the clinical record. There is no restriction on the domain of these Concepts, they just need to be Standard. Foreign key to CONCEPT.concept_id.',
  unit_concept_id LONG COMMENT 'There is currently no recommended unit for individual observation concepts. UNIT_SOURCE_VALUES should be mapped to a Standard Concept in the Unit domain that best represents the unit as given in the source data. ETL convention: There is no standardization requirement for units associated with OBSERVATION_CONCEPT_IDs, however, it is the responsibility of the ETL to choose the most plausible unit. If the source unit is NULL (applicable to cases when there\'s no numerical value or when it doesn\'t require a unit), keep unit_concept_id NULL as well. If there\'s no mapping of a source unit, populate unit_concept_id with 0. Foreign key to CONCEPT.concept_id.',
  provider_id LONG COMMENT 'The provider associated with the observation record, e.g. the provider who ordered the test or the provider who recorded the result. ETL convention: The ETL may need to make a choice as to which PROVIDER_ID to put here. Based on what is available this may or may not be different than the provider associated with the overall VISIT_OCCURRENCE record. For example the admitting vs attending physician on an EHR record. Foreign key to PROVIDER.provider_id.',
  visit_occurrence_id LONG COMMENT 'The visit during which the Observation occurred. ETL convention: Depending on the structure of the source data, this may have to be determined based on dates. If an OBSERVATION_DATE occurs within the start and end date of a Visit it is a valid ETL choice to choose the VISIT_OCCURRENCE_ID from the visit that subsumes it, even if not explicitly stated in the data. While not required, an attempt should be made to locate the VISIT_OCCURRENCE_ID of the observation record. If an observation is related to a visit explicitly in the source data, it is possible that the result date of the Observation falls outside of the bounds of the Visit dates. Foreign key to VISIT_OCCURRENCE.visit_occurrence_id.',
  visit_detail_id LONG COMMENT 'The VISIT_DETAIL record during which the Observation occurred. For example, if the Person was in the ICU at the time the VISIT_OCCURRENCE record would reflect the overall hospital stay and the VISIT_DETAIL record would reflect the ICU stay during the hospital visit. ETL convention: Same rules apply as for the VISIT_OCCURRENCE_ID. Foreign key to VISIT_DETAIL.visit_detail_id.',
  observation_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the Observation that occurred. For example, this could be an ICD10 or Read code. ETL convention: This code is mapped to a Standard Concept in the Standardized Vocabularies and the original code is stored here for reference.',
  observation_source_concept_id LONG COMMENT 'This is the concept representing the OBSERVATION_SOURCE_VALUE and may not necessarily be standard. This field is discouraged from use in analysis because it is not required to contain Standard Concepts that are used across the OHDSI community, and should only be used when Standard Concepts do not adequately represent the source detail for the Observation necessary for a given analytic use case. Consider using OBSERVATION_CONCEPT_ID instead to enable standardized analytics that can be consistent across the network. ETL convention: If the OBSERVATION_SOURCE_VALUE is coded in the source data using an OMOP supported vocabulary put the concept id representing the source value here. Foreign key to CONCEPT.concept_id.',
  unit_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the unit of the Observation that occurred. ETL convention: This code is mapped to a Standard Concept in the Standardized Vocabularies and the original code is stored here for reference.',
  qualifier_source_value STRING COMMENT 'This field houses the verbatim value from the source data representing the qualifier of the Observation that occurred. ETL convention: This code is mapped to a Standard Concept in the Standardized Vocabularies and the original code is stored here for reference.',
  value_source_value STRING COMMENT 'This field houses the verbatim result value of the Observation from the source data. Do not get confused with the Observation_source_value which captures source value of the observation mapped to observation_concept_id. This field is the observation result value from the source. ETL convention: If the observation_source_value was a question, for example, or an observation that requires a result then this field is the answer/ result from the source data. Store the verbatim value that represents the result of the observation_source_value.',
  observation_event_id LONG COMMENT 'If the Observation record is related to another record in the database, this field is the primary key of the linked record. ETL convention: Put the primary key of the linked record, if applicable, here. See the [ETL Conventions for the OBSERVATION](https://ohdsi.github.io/CommonDataModel/cdm54.html#observation) table for more details.',
  obs_event_field_concept_id LONG COMMENT 'If the Observation record is related to another record in the database, this field is the CONCEPT_ID that identifies which table the primary key of the linked record came from. ETL convention: Put the CONCEPT_ID that identifies which table and field the OBSERVATION_EVENT_ID came from. Foreign key to CONCEPT.concept_id.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'The OBSERVATION table captures clinical facts about a Person obtained in the context of examination, questioning or a procedure. Any data that cannot be represented by any other domains, such as social and lifestyle facts, medical history, family history, etc. are recorded here. Observations differ from Measurements in that they do not require a standardized test or some other activity to generate clinical fact. Typical observations are medical history, family history, the stated need for certain treatment, social circumstances, lifestyle choices, healthcare utilization patterns, etc. If the generation clinical facts requires a standardized testing such as lab testing or imaging and leads to a standardized result, the data item is recorded in the MEASUREMENT table. If the clinical fact observed determines a sign, symptom, diagnosis of a disease or other medical condition, it is recorded in the CONDITION_OCCURRENCE table. Valid Observation Concepts are not enforced to be from any dom...'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#observation',
  'omop.ohdsi.etl_conventions' = 'Records whose Source Values map to any domain besides Condition, Procedure, Drug, Specimen, Measurement or Device should be stored in the Observation table. Observations can be stored as attribute value pairs, with the attribute as the Observation Concept and the value representing the clinical fact. This fact can be a Concept (stored in VALUE_AS_CONCEPT), a numerical value (VALUE_AS_NUMBER) or a verbatim string (VALUE_AS_STRING). Even though Observations do not have an explicit result, the clinical fact can be stated separately from the type of Observation in the VALUE_AS_* fields. It is recommended for Observations that are suggestive statements of positive assertion should have a value of \'Yes\' (concept_id=4188539), recorded, even though the null value is the equivalent.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DEATH
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#death)

-- COMMAND ----------

CREATE OR REPLACE TABLE DEATH (
  person_id LONG COMMENT 'Foreign key to PERSON.person_id.',
  death_date DATE COMMENT 'The date the person was deceased. ETL convention: If the precise date include day or month is not known or not allowed, December is used as the default month, and the last day of the month the default day. For additional conventions related to this field, please refer to the [THEMIS repository](https://ohdsi.github.io/Themis/tag_death_date.html).',
  death_datetime TIMESTAMP COMMENT 'ETL convention: If you have date and time of death, populate death_datetime, otherwise leave NULL',
  death_type_concept_id LONG COMMENT 'This is the provenance of the death record, i.e., where it came from. It is possible that an administrative claims database would source death information from a government file so do not assume the Death Type is the same as the Visit Type, etc. ETL convention: Use the type concept that reflects the source of the death record. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Type+Concept&standardConcept=Standard&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.',
  cause_concept_id LONG COMMENT 'This is the Standard Concept representing the Person\'s cause of death, if available. ETL convention: There is no specified domain for this concept, just choose the Standard Concept Id that the Source Concept Id maps to. Foreign key to CONCEPT.concept_id.',
  cause_source_value STRING COMMENT 'ETL convention: If available, put the source code representing the cause of death here.',
  cause_source_concept_id LONG COMMENT 'ETL convention: If the cause of death was coded using a Vocabulary present in the OMOP Vocabularies (not necessarily a standard concept) put the CONCEPT_ID representing the cause of death here. Foreign key to CONCEPT.concept_id.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'The death domain contains the clinical event for how and when a Person dies. A person can have up to one record if the source system contains evidence about the Death, such as: Condition in an administrative claim, status of enrollment into a health plan, or explicit record in EHR data.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#death',
  'omop.ohdsi.etl_conventions' = 'For specific conventions on how to populate this table, please refer to the [THEMIS repository](https://ohdsi.github.io/Themis/death.html).'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### NOTE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#note)

-- COMMAND ----------

CREATE OR REPLACE TABLE NOTE (
  note_id LONG NOT NULL COMMENT 'A unique identifier for each note.',
  person_id LONG COMMENT 'Foreign key to PERSON.person_id.',
  note_date DATE COMMENT 'The date the note was recorded.',
  note_datetime TIMESTAMP COMMENT 'ETL convention: If time is not given set the time to NULL.',
  note_type_concept_id LONG COMMENT 'The provenance of the note. Most likely this will be EHR. ETL convention: Put the source system of the note, as in EHR record. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?standardConcept=Standard&domain=Type+Concept&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.',
  note_class_concept_id LONG COMMENT 'A Standard Concept Id representing the HL7 LOINC Document Type Vocabulary classification of the note. ETL convention: Map the note classification to a Standard Concept. For more information see the ETL Conventions in the description of the NOTE table. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?standardConcept=Standard&conceptClass=Doc+Kind&conceptClass=Doc+Role&conceptClass=Doc+Setting&conceptClass=Doc+Subject+Matter&conceptClass=Doc+Type+of+Service&domain=Meas+Value&page=1&pageSize=15&query=). This Concept can alternatively be represented by concepts with the relationship \'Kind of (LOINC)\' to [706391](https://athena.ohdsi.org/search-terms/terms/706391) (Note). Foreign key to CONCEPT.concept_id.',
  note_title STRING COMMENT 'The title of the note.',
  note_text STRING COMMENT 'The content of the note.',
  encoding_concept_id LONG COMMENT 'This is the Concept representing the character encoding type. ETL convention: Put the Concept Id that represents the encoding character type here. Currently the only option is UTF-8 ([32678](https://athena.ohdsi.org/search-terms/terms/32678)). It the note is encoded in any other type, like ASCII then put 0. Foreign key to CONCEPT.concept_id.',
  language_concept_id LONG COMMENT 'The language of the note. ETL convention: Use Concepts that are descendants of the concept [4182347](https://athena.ohdsi.org/search-terms/terms/4182347) (World Languages). Foreign key to CONCEPT.concept_id.',
  provider_id LONG COMMENT 'The Provider who wrote the note. ETL convention: The ETL may need to make a determination on which provider to put here. Foreign key to PROVIDER.provider_id.',
  visit_occurrence_id LONG COMMENT 'The Visit during which the note was written. Foreign key to VISIT_OCCURRENCE.visit_occurrence_id.',
  visit_detail_id LONG COMMENT 'The Visit Detail during which the note was written. Foreign key to VISIT_DETAIL.visit_detail_id.',
  note_source_value STRING COMMENT 'ETL convention: The source value mapped to the NOTE_CLASS_CONCEPT_ID.',
  note_event_id LONG COMMENT 'If the Note record is related to another record in the database, this field is the primary key of the linked record. ETL convention: Put the primary key of the linked record, if applicable, here.',
  note_event_field_concept_id LONG COMMENT 'If the Note record is related to another record in the database, this field is the CONCEPT_ID that identifies which table the primary key of the linked record came from. ETL convention: Put the CONCEPT_ID that identifies which table and field the NOTE_EVENT_ID came from. Foreign key to CONCEPT.concept_id.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'The NOTE table captures unstructured information that was recorded by a provider about a patient in free text (in ASCII, or preferably in UTF8 format) notes on a given date. The type of note_text is CLOB or varchar(MAX) depending on RDBMS.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#note',
  'omop.ohdsi.etl_conventions' = 'HL7/LOINC CDO is a standard for consistent naming of documents to support a range of use cases: retrieval, organization, display, and exchange. It guides the creation of LOINC codes for clinical notes. CDO annotates each document with 5 dimensions: - **Kind of Document**: Characterizes the general structure of the document at a macro level (e.g. Anesthesia Consent) - **Type of Service**: Characterizes the kind of service or activity (e.g. evaluations, consultations, and summaries). The notion of time sequence, e.g., at the beginning (admission) at the end (discharge) is subsumed in this axis. Example: Discharge Teaching. - **Setting**: Setting is an extension of CMS\'s definitions (e.g. Inpatient, Outpatient) - **Subject Matter Domain (SMD)**: Characterizes the subject matter domain of a note (e.g. Anesthesiology) - **Role**: Characterizes the training or professional level of the author of the document, but does not break down to specialty or subspecialty (e.g. Physician) Each combination of these 5 dimensions rolls up to a unique LOINC code. According to CDO requirements, only 2 of the 5 dimensions are required to properly annotate a document; Kind of Document and any one of the other 4 dimensions. However, not all the permutations of the CDO dimensions will necessarily yield an existing LOINC code. Each of these dimensions are contained in the OMOP Vocabulary under the domain of \'Meas Value\' with each dimension represented as a Concept Class.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### NOTE_NLP
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#note_nlp)

-- COMMAND ----------

CREATE OR REPLACE TABLE NOTE_NLP (
  note_nlp_id LONG NOT NULL COMMENT 'A unique identifier for the NLP record.',
  note_id LONG COMMENT 'This is the NOTE_ID for the NOTE record the NLP record is associated to. Foreign key to NOTE.note_id.',
  section_concept_id LONG COMMENT 'ETL convention: The SECTION_CONCEPT_ID should be used to represent the note section contained in the NOTE_NLP record. These concepts can be found as parts of document panels and are based on the type of note written, i.e. a discharge summary. These panels can be found as concepts with the relationship \'Subsumes\' to CONCEPT_ID [45875957](https://athena.ohdsi.org/search-terms/terms/45875957). Foreign key to CONCEPT.concept_id.',
  snippet STRING COMMENT 'A small window of text surrounding the term',
  offset STRING COMMENT 'Character offset of the extracted term in the input note',
  lexical_variant STRING COMMENT 'Raw text extracted from the NLP tool.',
  note_nlp_concept_id LONG COMMENT 'Foreign key to CONCEPT.concept_id.',
  note_nlp_source_concept_id LONG COMMENT 'Foreign key to CONCEPT.concept_id.',
  nlp_system STRING COMMENT 'ETL convention: Name and version of the NLP system that extracted the term. Useful for data provenance.',
  nlp_date DATE COMMENT 'The date of the note processing.',
  nlp_datetime TIMESTAMP COMMENT 'The date and time of the note processing.',
  term_exists STRING COMMENT 'ETL convention: Term_exists is defined as a flag that indicates if the patient actually has or had the condition. Any of the following modifiers would make Term_exists false: Negation = true Subject = [anything other than the patient] Conditional = true/li> Rule_out = true Uncertain = very low certainty or any lower certainties A complete lack of modifiers would make Term_exists true.',
  term_temporal STRING COMMENT 'ETL convention: Term_temporal is to indicate if a condition is present or just in the past. The following would be past:<br><br> - History = true - Concept_date = anything before the time of the report',
  term_modifiers STRING COMMENT 'ETL convention: For the modifiers that are there, they would have to have these values:<br><br> - Negation = false - Subject = patient - Conditional = false - Rule_out = false - Uncertain = true or high or moderate or even low (could argue about low). Term_modifiers will concatenate all modifiers for different types of entities (conditions, drugs, labs etc) into one string. Lab values will be saved as one of the modifiers.'
) USING DELTA
COMMENT 'The NOTE_NLP table encodes all output of NLP on clinical notes. Each row represents a single extracted term from a note.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#note_nlp'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### SPECIMEN
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#specimen)

-- COMMAND ----------

CREATE OR REPLACE TABLE SPECIMEN (
  specimen_id LONG NOT NULL COMMENT 'Unique identifier for each specimen.',
  person_id LONG COMMENT 'The person from whom the specimen is collected. Foreign key to PERSON.person_id.',
  specimen_concept_id LONG COMMENT 'ETL convention: The standard CONCEPT_ID that the SPECIMEN_SOURCE_VALUE maps to in the specimen domain. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Specimen&standardConcept=Standard&page=1&pageSize=15&query=) Foreign key to CONCEPT.concept_id.',
  specimen_type_concept_id LONG COMMENT 'ETL convention: Put the source of the specimen record, as in an EHR system. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?standardConcept=Standard&domain=Type+Concept&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.',
  specimen_date DATE COMMENT 'The date the specimen was collected.',
  specimen_datetime TIMESTAMP,
  quantity DOUBLE COMMENT 'The amount of specimen collected from the person.',
  unit_concept_id LONG COMMENT 'The unit for the quantity of the specimen. ETL convention: Map the UNIT_SOURCE_VALUE to a Standard Concept in the Unit domain. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Unit&standardConcept=Standard&page=1&pageSize=15&query=). If the source unit is NULL (applicable to cases when there\'s no numerical value or when it doesn\'t require a unit), keep unit_concept_id NULL as well. If there\'s no mapping of a source unit, populate unit_concept_id with 0. Foreign key to CONCEPT.concept_id.',
  anatomic_site_concept_id LONG COMMENT 'This is the site on the body where the specimen is from. ETL convention: Map the ANATOMIC_SITE_SOURCE_VALUE to a Standard Concept in the Spec Anatomic Site domain. This should be coded at the lowest level of granularity [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?standardConcept=Standard&domain=Spec+Anatomic+Site&conceptClass=Body+Structure&page=4&pageSize=15&query=) Foreign key to CONCEPT.concept_id.',
  disease_status_concept_id LONG COMMENT 'Foreign key to CONCEPT.concept_id.',
  specimen_source_id STRING COMMENT 'This is the identifier for the specimen from the source system.',
  specimen_source_value STRING,
  unit_source_value STRING COMMENT 'ETL convention: This unit for the quantity of the specimen, as represented in the source.',
  anatomic_site_source_value STRING COMMENT 'ETL convention: This is the site on the body where the specimen was taken from, as represented in the source.',
  disease_status_source_value STRING
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'The specimen domain contains the records identifying biological samples from a person.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#specimen',
  'omop.ohdsi.etl_conventions' = 'Anatomic site is coded at the most specific level of granularity possible, such that higher level classifications can be derived using the Standardized Vocabularies.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### FACT_RELATIONSHIP
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#fact_relationship)

-- COMMAND ----------

CREATE OR REPLACE TABLE FACT_RELATIONSHIP (
  domain_concept_id_1 LONG COMMENT 'Foreign key to CONCEPT.concept_id.',
  fact_id_1 LONG,
  domain_concept_id_2 LONG COMMENT 'Foreign key to CONCEPT.concept_id.',
  fact_id_2 LONG,
  relationship_concept_id LONG COMMENT 'Foreign key to CONCEPT.concept_id.'
) USING DELTA
COMMENT 'The FACT_RELATIONSHIP table contains records about the relationships between facts stored as records in any table of the CDM. Relationships can be defined between facts from the same domain, or different domains. Examples of Fact Relationships include: [Person relationships](https://athena.ohdsi.org/search-terms/terms?domain=Relationship&standardConcept=Standard&page=2&pageSize=15&query=) (parent-child), care site relationships (hierarchical organizational structure of facilities within a health system), indication relationship (between drug exposures and associated conditions), usage relationships (of devices during the course of an associated procedure), or facts derived from one another (measurements derived from an associated specimen).'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized clinical data',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#fact_relationship',
  'omop.ohdsi.etl_conventions' = 'All relationships are directional, and each relationship is represented twice symmetrically within the FACT_RELATIONSHIP table. For example, two persons if person_id = 1 is the mother of person_id = 2 two records are in the FACT_RELATIONSHIP table (all strings in fact concept_id records in the Concept table: - Person, 1, Person, 2, parent of - Person, 2, Person, 1, child of'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Standardized health system

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### LOCATION
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#location)

-- COMMAND ----------

CREATE OR REPLACE TABLE LOCATION (
  location_id LONG NOT NULL COMMENT 'The unique key given to a unique Location. ETL convention: Each instance of a Location in the source data should be assigned this unique key.',
  address_1 STRING COMMENT 'This is the first line of the address.',
  address_2 STRING COMMENT 'This is the second line of the address',
  city STRING,
  state STRING,
  zip STRING COMMENT 'ETL convention: Zip codes are handled as strings of up to 9 characters length. For US addresses, these represent either a 3-digit abbreviated Zip code as provided by many sources for patient protection reasons, the full 5-digit Zip or the 9-digit (ZIP + 4) codes. Unless for specific reasons analytical methods should expect and utilize only the first 3 digits. For international addresses, different rules apply.',
  county STRING,
  location_source_value STRING COMMENT 'ETL convention: Put the verbatim value for the location here, as it shows up in the source.',
  country_concept_id LONG COMMENT 'The Concept Id representing the country. Values should conform to the [Geography](https://athena.ohdsi.org/search-terms/terms?domain=Geography&standardConcept=Standard&vocabulary=OSM&vocabulary=SNOMED&conceptClass=2nd+level&conceptClass=Location&page=1&pageSize=500&query=) domain. Foreign key to CONCEPT.concept_id.',
  country_source_value STRING COMMENT 'The name of the country.',
  latitude DOUBLE COMMENT 'ETL convention: Must be between -90 and 90.',
  longitude DOUBLE COMMENT 'ETL convention: Must be between -180 and 180.'
) USING DELTA
COMMENT 'The LOCATION table represents a generic way to capture physical location or address information of Persons and Care Sites. The current iteration of the LOCATION table is US centric. Until a major release to correct this, certain fields can be used to represent different international values. <br><br> - STATE can also be used for province or district<br>- ZIP is also the postal code or postcode <br>- COUNTY can also be used to represent region'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized health system',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#location',
  'omop.ohdsi.etl_conventions' = 'Each address or Location is unique and is present only once in the table. Locations do not contain names, such as the name of a hospital. In order to construct a full address that can be used in the postal service, the address information from the Location needs to be combined with information from the Care Site.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CARE_SITE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#care_site)

-- COMMAND ----------

CREATE OR REPLACE TABLE CARE_SITE (
  care_site_id LONG NOT NULL COMMENT 'ETL convention: Assign an ID to each combination of a location and nature of the site - the latter could be the Place of Service, name or another characteristic in your source data.',
  care_site_name STRING COMMENT 'The name of the care_site as it appears in the source data',
  place_of_service_concept_id LONG COMMENT 'This is a high-level way of characterizing a Care Site. Typically, however, Care Sites can provide care in multiple settings (inpatient, outpatient, etc.) and this granularity should be reflected in the visit. ETL convention: Choose the concept in the visit domain that best represents the setting in which healthcare is provided in the Care Site. If most visits in a Care Site are Inpatient, then the place_of_service_concept_id should represent Inpatient. If information is present about a unique Care Site (e.g. Pharmacy) then a Care Site record should be created. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Visit&standardConcept=Standard&page=2&pageSize=15&query=). For information about how to populate this field please see the [THEMIS Conventions](https://ohdsi.github.io/Themis/tag_place_of_service.html). Foreign key to CONCEPT.concept_id.',
  location_id LONG COMMENT 'The location_id from the LOCATION table representing the physical location of the care_site. Foreign key to LOCATION.location_id.',
  care_site_source_value STRING COMMENT 'The identifier of the care_site as it appears in the source data. This could be an identifier separate from the name of the care_site.',
  place_of_service_source_value STRING COMMENT 'ETL convention: Put the place of service of the care_site as it appears in the source data.'
) USING DELTA
COMMENT 'The CARE_SITE table contains a list of uniquely identified institutional (physical or organizational) units where healthcare delivery is practiced (offices, wards, hospitals, clinics, etc.).'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized health system',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#care_site',
  'omop.ohdsi.etl_conventions' = 'Care site is a unique combination of location_id and nature of the site - the latter could be the place of service, name, or another characteristic in your source data. Care site does not take into account the provider (human) information such a specialty. Many source data do not make a distinction between individual and institutional providers. The CARE_SITE table contains the institutional providers. If the source, instead of uniquely identifying individual Care Sites, only provides limited information such as Place of Service, generic or "pooled" Care Site records are listed in the CARE_SITE table. There can be hierarchical and business relationships between Care Sites. For example, wards can belong to clinics or departments, which can in turn belong to hospitals, which in turn can belong to hospital systems, which in turn can belong to HMOs.The relationships between Care Sites are defined in the FACT_RELATIONSHIP table.<br><br>For additional detailed conventions on how to populate this table, please refer to [THEMIS repository](https://ohdsi.github.io/Themis/care_site.html).'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### PROVIDER
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#provider)

-- COMMAND ----------

CREATE OR REPLACE TABLE PROVIDER (
  provider_id LONG NOT NULL COMMENT 'It is assumed that every provider with a different unique identifier is in fact a different person and should be treated independently. ETL convention: This identifier can be the original id from the source data provided it is an integer, otherwise it can be an autogenerated number.',
  provider_name STRING COMMENT 'This field contains information that describes a healthcare provider. ETL convention: This field is not required for identifying the Provider\'s actual identity. Instead, its purpose is to uniquely and/or anonymously identify providers of care across the database.',
  npi STRING COMMENT 'This is the National Provider Number issued to health care providers in the US by the Centers for Medicare and Medicaid Services (CMS).',
  dea STRING COMMENT 'This is the identifier issued by the DEA, a US federal agency, that allows a provider to write prescriptions for controlled substances.',
  specialty_concept_id LONG COMMENT 'This field either represents the most common specialty that occurs in the data or the most specific concept that represents all specialties listed, should the provider have more than one. This includes physician specialties such as internal medicine, emergency medicine, etc. and allied health professionals such as nurses, midwives, and pharmacists. ETL convention: If a Provider has more than one Specialty, there are two options: 1. Choose a concept_id which is a common ancestor to the multiple specialties, or, 2. Choose the specialty that occurs most often for the provider. Concepts in this field should be Standard with a domain of Provider. [Accepted Concepts](http://athena.ohdsi.org/search-terms/terms?domain=Provider&standardConcept=Standard&page=1&pageSize=15&query=). Foreign key to CONCEPT.concept_id.',
  care_site_id LONG COMMENT 'This is the CARE_SITE_ID for the location that the provider primarily practices in. ETL convention: If a Provider has more than one Care Site, the main or most often exerted CARE_SITE_ID should be recorded. Foreign key to CARE_SITE.care_site_id.',
  year_of_birth LONG,
  gender_concept_id LONG COMMENT 'This field represents the recorded gender of the provider in the source data. ETL convention: If given, put a concept from the gender domain representing the recorded gender of the provider. [Accepted Concepts](http://athena.ohdsi.org/search-terms/terms?domain=Gender&standardConcept=Standard&page=1&pageSize=15&query=). Foreign key to CONCEPT.concept_id.',
  provider_source_value STRING COMMENT 'Use this field to link back to providers in the source data. This is typically used for error checking of ETL logic. ETL convention: Some use cases require the ability to link back to providers in the source data. This field allows for the storing of the provider identifier as it appears in the source.',
  specialty_source_value STRING COMMENT 'This refers to the specific type of healthcare provider or field of expertise listed in the source data, encompassing physician specialties like internal medicine, emergency medicine, etc., as well as allied health professionals such as nurses, midwives, and pharmacists. It covers medical specialties like surgery, internal medicine, and radiology, while other services like prosthetics, acupuncture, and physical therapy fall under the domain of "Service." ETL convention: The type of provider and their specialty should be entered as they appear in the source data. The decision to use either the coded value or the text description is left to the discretion of the ETL-er.',
  specialty_source_concept_id LONG COMMENT 'This is often zero as many sites use proprietary codes to store physician speciality. ETL convention: If the source data codes provider specialty in an OMOP supported vocabulary store the concept_id here. Foreign key to CONCEPT.concept_id.',
  gender_source_value STRING COMMENT 'This is provider\'s gender as it appears in the source data. ETL convention: Put the provider\'s gender as it appears in the source data. This field is up to the discretion of the ETL-er as to whether this should be the coded value from the source or the text description of the lookup value.',
  gender_source_concept_id LONG COMMENT 'This is often zero as many sites use proprietary codes to store provider gender. ETL convention: If the source data codes provider gender in an OMOP supported vocabulary store the concept_id here. Foreign key to CONCEPT.concept_id.'
) USING DELTA
COMMENT 'The PROVIDER table contains a list of uniquely identified healthcare providers; duplication is not allowed. These are individuals providing hands-on healthcare to patients, such as physicians, nurses, midwives, physical therapists etc. Many sources do not make a distinction between individual and institutional providers. The PROVIDER table contains the individual providers. If the source only provides limited information such as specialty instead of uniquely identifying individual providers, generic or \'pooled\' Provider records are listed in the PROVIDER table.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized health system',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#provider'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Standardized health economics

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### PAYER_PLAN_PERIOD
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#payer_plan_period)

-- COMMAND ----------

CREATE OR REPLACE TABLE PAYER_PLAN_PERIOD (
  payer_plan_period_id LONG NOT NULL COMMENT 'A unique identifier for each unique combination of a Person, Payer, Plan, and Period of time.',
  person_id LONG COMMENT 'The Person covered by the Plan. ETL convention: A single Person can have multiple, overlapping, PAYER_PLAN_PERIOD records Foreign key to PERSON.person_id.',
  payer_plan_period_start_date DATE COMMENT 'Start date of Plan coverage.',
  payer_plan_period_end_date DATE COMMENT 'End date of Plan coverage.',
  payer_concept_id LONG COMMENT 'This field represents the organization who reimburses the provider which administers care to the Person. ETL convention: Map the payer directly to a standard CONCEPT_ID with the domain_id of \'Payer\' ([Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Payer&standardConcept=Standard&page=1&pageSize=15&query=)). This vocabulary is not exhaustive so if there is a value missing, please see the [custom concepts](https://ohdsi.github.io/CommonDataModel/customConcepts.html) page. Foreign key to CONCEPT.concept_id.',
  payer_source_value STRING COMMENT 'This is the Payer as it appears in the source data.',
  payer_source_concept_id LONG COMMENT 'ETL convention: If the source data codes the Payer in an OMOP supported vocabulary store the concept_id here. Foreign key to CONCEPT.concept_id.',
  plan_concept_id LONG COMMENT 'This field represents the specific health benefit Plan the Person is enrolled in. ETL convention: Map the Plan directly to a standard CONCEPT_ID in the \'Plan\' vocabulary ([Accepted Concepts](http://athena.ohdsi.org/search-terms/terms?domain=Plan&standardConcept=Standard&page=1&pageSize=15&query=)). This vocabulary is not exhaustive so if there is a value missing, please see the [custom concepts](https://ohdsi.github.io/CommonDataModel/customConcepts.html) page. Foreign key to CONCEPT.concept_id.',
  plan_source_value STRING COMMENT 'This is the health benefit Plan of the Person as it appears in the source data.',
  plan_source_concept_id LONG COMMENT 'ETL convention: If the source data codes the Plan in an OMOP supported vocabulary store the concept_id here. Foreign key to CONCEPT.concept_id.',
  sponsor_concept_id LONG COMMENT 'This field represents the sponsor of the Plan who finances the Plan. This includes self-insured, small group health plan and large group health plan. ETL convention: Map the sponsor directly to a standard CONCEPT_ID with the domain_id of \'Sponsor\' ([Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Sponsor&standardConcept=Standard&page=1&pageSize=15&query=)). This vocabulary is not exhaustive so if there is a value missing, please see the [custom concepts](https://ohdsi.github.io/CommonDataModel/customConcepts.html) page. Foreign key to CONCEPT.concept_id.',
  sponsor_source_value STRING COMMENT 'The Plan sponsor as it appears in the source data.',
  sponsor_source_concept_id LONG COMMENT 'ETL convention: If the source data codes the sponsor in an OMOP supported vocabulary store the concept_id here. Foreign key to CONCEPT.concept_id.',
  family_source_value STRING COMMENT 'The common identifier for all people (often a family) that covered by the same policy. ETL convention: Often these are the common digits of the enrollment id of the policy members.',
  stop_reason_concept_id LONG COMMENT 'This field represents the reason the Person left the Plan, if known. ETL convention: Map the stop reason directly to a standard CONCEPT_ID with a domain of \'Plan Stop Reason\' ([Accepted Concepts](http://athena.ohdsi.org/search-terms/terms?domain=Plan+Stop+Reason&standardConcept=Standard&page=1&pageSize=15&query=)). If one does not exist visit the [Custom Concepts](https://ohdsi.github.io/CommonDataModel/customConcepts.html) pate for more information. Foreign key to CONCEPT.concept_id.',
  stop_reason_source_value STRING COMMENT 'The Plan stop reason as it appears in the source data.',
  stop_reason_source_concept_id LONG COMMENT 'ETL convention: If the source data codes the stop reason in an OMOP supported vocabulary store the concept_id here. Foreign key to CONCEPT.concept_id.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'The PAYER_PLAN_PERIOD table captures details of the period of time that a Person is continuously enrolled under a specific health Plan benefit structure from a given Payer. Each Person receiving healthcare is typically covered by a health benefit plan, which pays for (fully or partially), or directly provides, the care. These benefit plans are provided by payers, such as health insurances or state or government agencies. In each plan the details of the health benefits are defined for the Person or her family, and the health benefit Plan might change over time typically with increasing utilization (reaching certain cost thresholds such as deductibles), plan availability and purchasing choices of the Person. The unique combinations of Payer organizations, health benefit Plans and time periods in which they are valid for a Person are recorded in this table. A Person can have multiple, overlapping, Payer_Plan_Periods in this table. For example, medical and drug coverage in the US can be...'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized health economics',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#payer_plan_period'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### COST
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#cost)

-- COMMAND ----------

CREATE OR REPLACE TABLE COST (
  cost_id LONG NOT NULL COMMENT 'ETL convention: A unique identifier for each COST record.',
  cost_event_id LONG COMMENT 'ETL convention: A foreign key identifier to the event (e.g. Measurement, Procedure, Visit, Drug Exposure, etc) record for which cost data are recorded.',
  cost_domain_id STRING COMMENT 'ETL convention: The concept representing the domain of the cost event, from which the corresponding table can be inferred that contains the entity for which cost information is recorded. Foreign key to DOMAIN.domain_id.',
  cost_type_concept_id LONG COMMENT 'The concept referenced in this field defines the source of the cost information, and therefore the perspective. It could be from the perspective of the payer, or the perspective of the provider. Therefore, cost really means either cost or revenue, and the direction of funds (incoming and outgoing) as well as the modus of its calculation is defined by this field. ETL convention: A foreign key identifier to a concept in the CONCEPT table for the provenance or the source of the COST data: Calculated from insurance claim information, provider revenue, calculated from cost-to-charge ratio, reported from accounting database, etc. Foreign key to CONCEPT.concept_id.',
  currency_concept_id LONG COMMENT 'ETL convention: A foreign key identifier to the concept representing the 3-letter code used to delineate international currencies, such as USD for US Dollar. Foreign key to CONCEPT.concept_id.',
  total_charge DOUBLE COMMENT 'ETL convention: The total amount charged by some provider of goods or services (e.g. hospital, physician pharmacy, dme provider) to payers (insurance companies, the patient).',
  total_cost DOUBLE COMMENT 'The cost of the goods or services the provider provides is often not known directly, but derived from the hospital charges multiplied by an average cost-to-charge ratio. This data is currently available for NIS datasets, or any other HCUP datasets. ETL convention: The cost of the goods or services the provider provides is often not known directly, but derived from the hospital charges multiplied by an average cost-to-charge ratio. This data is currently available for NIS datasets, or any other HCUP datasets.',
  total_paid DOUBLE COMMENT 'This field is calculated using the following formula: paid_by_payer + paid_by_patient + paid_by_primary. In claims data, this field is considered the calculated field the payer expects the provider to get reimbursed for goods and services, based on the payer\'s contractual obligations. ETL convention: The total amount actually paid from all payers for goods or services of the provider.',
  paid_by_payer DOUBLE COMMENT 'In claims data, generally there is one field representing the total payment from the payer for the service/device/drug. However, this field could be a calculated field if the source data provides separate payment information for the ingredient cost and the dispensing fee in case of prescription benefits. If there is more than one Payer in the source data, several cost records indicate that fact. The Payer reporting this reimbursement should be indicated under the payer_plan_id field. ETL convention: The amount paid by the Payer for the goods or services.',
  paid_by_patient DOUBLE COMMENT 'This field is most often used in claims data to report the contracted amount the patient is responsible for reimbursing the provider for the goods and services she received. This is a calculated field using the following formula: paid_patient_copay + paid_patient_coinsurance + paid_patient_deductible. ETL convention: The total amount paid by the Person as a share of the expenses.',
  paid_patient_copay DOUBLE COMMENT 'The paid_patient_copay field is only used for reporting a patient\'s copay amount reported on an insurance claim. This field contributes to the paid_by_patient variable. ETL convention: The amount paid by the Person as a fixed contribution to the expenses.',
  paid_patient_coinsurance DOUBLE COMMENT 'The paid_patient_coinsurance field is only used for reporting a patient\'s coinsurance amount reported on an insurance claim. This field contributes to the paid_by_patient variable. ETL convention: The amount paid by the Person as a joint assumption of risk. Typically, this is a percentage of the expenses defined by the Payer Plan after the Person\'s deductible is exceeded.',
  paid_patient_deductible DOUBLE COMMENT 'The paid_patient_deductible field is only used for reporting a patient\'s deductible amount reported on an insurance claim. This field contributes to the paid_by_patient variable. ETL convention: The amount paid by the Person that is counted toward the deductible defined by the Payer Plan. paid_patient_deductible does contribute to the paid_by_patient variable.',
  paid_by_primary DOUBLE COMMENT 'The paid_by_primary field is only used for reporting a patient\'s primary insurance payment amount reported on the secondary payer insurance claim. If the source data has actual primary insurance payments, then the primary insurance payment should have its own cost record with a payer_plan_id set to the applicable payer. ETL convention: The amount paid by a primary Payer through the coordination of benefits.',
  paid_ingredient_cost DOUBLE COMMENT 'ETL convention: Drug costs are composed of ingredient cost (the amount charged by the wholesale distributor or manufacturer), the dispensing fee (the amount charged by the pharmacy) and the sales tax.',
  paid_dispensing_fee DOUBLE COMMENT 'ETL convention: Drug costs are composed of ingredient cost (the amount charged by the wholesale distributor or manufacturer), the dispensing fee (the amount charged by the pharmacy) and the sales tax.',
  payer_plan_period_id LONG COMMENT 'ETL convention: A foreign key to the PAYER_PLAN_PERIOD table, where the details of the Payer, Plan and Family are stored. Record the payer_plan_id that relates to the payer who contributed to the paid_by_payer field.',
  amount_allowed DOUBLE COMMENT 'This information is generally available in claims data. This is similar to the total_paid amount in that it shows what the payer expects the provider to be reimbursed after the payer and patient pay. This differs from the total_paid amount in that it is not a calculated field, but a field available directly in claims data. The field is payer-specific and the payer should be indicated by the payer_plan_id field. ETL convention: The contracted amount agreed between the payer and provider.',
  revenue_code_concept_id LONG COMMENT 'Revenue codes are a method to charge for a class of procedures and conditions in the U.S. hospital system. ETL convention: A foreign key referring to a Standard Concept ID in the Standardized Vocabularies for Revenue codes. Foreign key to CONCEPT.concept_id.',
  revenue_code_source_value STRING COMMENT 'Revenue codes are a method to charge for a class of procedures and conditions in the U.S. hospital system. ETL convention: The source code for the Revenue code as it appears in the source data, stored here for reference.',
  drg_concept_id LONG COMMENT 'DRG is a system to classify hospital cases into one of approximately 500 groups for reimbursement purposes. They have been used in the United States since 1983. ETL convention: A foreign key referring to a Standard Concept ID in the Standardized Vocabularies for DRG codes. Foreign key to CONCEPT.concept_id.',
  drg_source_value STRING COMMENT 'Diagnosis Related Groups are US codes used to classify hospital cases into one of approximately 500 groups. ETL convention: The source code for the 3-digit DRG source code as it appears in the source data, stored here for reference.'
) USING DELTA
COMMENT 'The COST table captures records containing the cost of any medical event recorded in one of the OMOP clinical event tables such as DRUG_EXPOSURE, PROCEDURE_OCCURRENCE, VISIT_OCCURRENCE, VISIT_DETAIL, DEVICE_OCCURRENCE, OBSERVATION or MEASUREMENT. Each record in the cost table account for the amount of money transacted for the clinical event. So, the COST table may be used to represent both receivables (charges) and payments (paid), each transaction type represented by its COST_CONCEPT_ID. The COST_TYPE_CONCEPT_ID field will use concepts in the Standardized Vocabularies to designate the source (provenance) of the cost data. A reference to the health plan information in the PAYER_PLAN_PERIOD table is stored in the record for information used for the adjudication system to determine the persons benefit for the clinical event. When dealing with summary costs, the cost of the goods or services the provider provides is often not known directly, but derived from the hospital charges multip...'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized health economics',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#cost',
  'omop.ohdsi.etl_conventions' = 'One cost record is generated for each response by a payer. In a claims databases, the payment and payment terms reported by the payer for the goods or services billed will generate one cost record. If the source data has payment information for more than one payer (i.e. primary insurance and secondary insurance payment for one entity), then a cost record is created for each reporting payer. Therefore, it is possible for one procedure to have multiple cost records for each payer, but typically it contains one or no record per entity. Payer reimbursement cost records will be identified by using the PAYER_PLAN_ID field. Drug costs are composed of ingredient cost (the amount charged by the wholesale distributor or manufacturer), the dispensing fee (the amount charged by the pharmacy and the sales tax).'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Standardized derived elements

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### CONDITION_ERA
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_era)

-- COMMAND ----------

CREATE OR REPLACE TABLE CONDITION_ERA (
  condition_era_id LONG NOT NULL,
  person_id LONG COMMENT 'Foreign key to PERSON.person_id.',
  condition_concept_id LONG COMMENT 'The Concept Id representing the Condition. Foreign key to CONCEPT.concept_id.',
  condition_era_start_date DATE COMMENT 'The start date for the Condition Era constructed from the individual instances of Condition Occurrences. It is the start date of the very first chronologically recorded instance of the condition with at least 31 days since any prior record of the same Condition.',
  condition_era_end_date DATE COMMENT 'The end date for the Condition Era constructed from the individual instances of Condition Occurrences. It is the end date of the final continuously recorded instance of the Condition.',
  condition_occurrence_count LONG COMMENT 'The number of individual Condition Occurrences used to construct the condition era.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'A Condition Era is defined as a span of time when the Person is assumed to have a given condition. Similar to Drug Eras, Condition Eras are chronological periods of Condition Occurrence and every Condition Occurrence record should be part of a Condition Era. Combining individual Condition Occurrences into a single Condition Era serves two purposes: - It allows aggregation of chronic conditions that require frequent ongoing care, instead of treating each Condition Occurrence as an independent event. - It allows aggregation of multiple, closely timed doctor visits for the same Condition to avoid double-counting the Condition Occurrences. For example, consider a Person who visits her Primary Care Physician (PCP) and who is referred to a specialist. At a later time, the Person visits the specialist, who confirms the PCP\'s original diagnosis and provides the appropriate treatment to resolve the condition. These two independent doctor visits should be aggregated into one Condition Era.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized derived elements',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_era',
  'omop.ohdsi.etl_conventions' = 'Each Condition Era corresponds to one or many Condition Occurrence records that form a continuous interval. The condition_concept_id field contains Concepts that are identical to those of the CONDITION_OCCURRENCE table records that make up the Condition Era. In contrast to Drug Eras, Condition Eras are not aggregated to contain Conditions of different hierarchical layers. The SQl Script for generating CONDITION_ERA records can be found [here](https://ohdsi.github.io/CommonDataModel/sqlScripts.html#condition_eras) The Condition Era Start Date is the start date of the first Condition Occurrence. The Condition Era End Date is the end date of the last Condition Occurrence. Condition Eras are built with a Persistence Window of 30 days, meaning, if no occurrence of the same condition_concept_id happens within 30 days of any one occurrence, it will be considered the condition_era_end_date.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DRUG_ERA
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_era)

-- COMMAND ----------

CREATE OR REPLACE TABLE DRUG_ERA (
  drug_era_id LONG NOT NULL,
  person_id LONG COMMENT 'Foreign key to PERSON.person_id.',
  drug_concept_id LONG COMMENT 'The drug_concept_id should conform to the concept class \'ingredient\' as the drug_era is an era of time where a person is exposed to a particular drug ingredient. Foreign key to CONCEPT.concept_id.',
  drug_era_start_date DATE COMMENT 'ETL convention: The Drug Era Start Date is the start date of the first Drug Exposure for a given ingredient, with at least 31 days since the previous exposure.',
  drug_era_end_date DATE COMMENT 'ETL convention: The Drug Era End Date is the end date of the last Drug Exposure. The End Date of each Drug Exposure is either taken from the field drug_exposure_end_date or, as it is typically not available, inferred using the following rules: For pharmacy prescription data, the date when the drug was dispensed plus the number of days of supply are used to extrapolate the End Date for the Drug Exposure. Depending on the country-specific healthcare system, this supply information is either explicitly provided in the day_supply field or inferred from package size or similar information. For Procedure Drugs, usually the drug is administered on a single date (i.e., the administration date). A standard Persistence Window of 30 days (gap, slack) is permitted between two subsequent such extrapolated DRUG_EXPOSURE records to be considered to be merged into a single Drug Era.',
  drug_exposure_count LONG COMMENT 'The count of grouped DRUG_EXPOSURE records that were included in the DRUG_ERA row',
  gap_days LONG COMMENT 'ETL convention: The Gap Days determine how many total drug-free days are observed between all Drug Exposure events that contribute to a DRUG_ERA record. It is assumed that the drugs are "not stockpiled" by the patient, i.e. that if a new drug prescription or refill is observed (a new DRUG_EXPOSURE record is written), the remaining supply from the previous events is abandoned. The difference between Persistence Window and Gap Days is that the former is the maximum drug-free time allowed between two subsequent DRUG_EXPOSURE records, while the latter is the sum of actual drug-free days for the given Drug Era under the above assumption of non-stockpiling.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'A Drug Era is defined as a span of time when the Person is assumed to be exposed to a particular active ingredient. A Drug Era is not the same as a Drug Exposure: Exposures are individual records corresponding to the source when Drug was delivered to the Person, while successive periods of Drug Exposures are combined under certain rules to produce continuous Drug Eras. Every record in the DRUG_EXPOSURE table should be part of a drug era based on the dates of exposure.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized derived elements',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_era',
  'omop.ohdsi.etl_conventions' = 'The SQL script for generating DRUG_ERA records can be found [here](https://ohdsi.github.io/CommonDataModel/sqlScripts.html#drug_eras).'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### DOSE_ERA
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#dose_era)

-- COMMAND ----------

CREATE OR REPLACE TABLE DOSE_ERA (
  dose_era_id LONG NOT NULL,
  person_id LONG COMMENT 'Foreign key to PERSON.person_id.',
  drug_concept_id LONG COMMENT 'The Concept Id representing the specific drug ingredient. Foreign key to CONCEPT.concept_id.',
  unit_concept_id LONG COMMENT 'The Concept Id representing the unit of the specific drug ingredient. Foreign key to CONCEPT.concept_id.',
  dose_value DOUBLE COMMENT 'The numeric value of the dosage of the drug_ingredient.',
  dose_era_start_date DATE COMMENT 'The date the Person started on the specific dosage, with at least 31 days since any prior exposure.',
  dose_era_end_date DATE COMMENT 'ETL convention: The date the Person was no longer exposed to the dosage of the specific drug ingredient. An era is ended if there are 31 days or more between dosage records.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'A Dose Era is defined as a span of time when the Person is assumed to be exposed to a constant dose of a specific active ingredient.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized derived elements',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#dose_era',
  'omop.ohdsi.etl_conventions' = 'Dose Eras will be derived from records in the DRUG_EXPOSURE table and the Dose information from the DRUG_STRENGTH table using a standardized algorithm. Dose Form information is not taken into account. So, if the patient changes between different formulations, or different manufacturers with the same formulation, the Dose Era is still spanning the entire time of exposure to the Ingredient.'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### EPISODE
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#episode)

-- COMMAND ----------

CREATE OR REPLACE TABLE EPISODE (
  episode_id LONG NOT NULL COMMENT 'A unique identifier for each Episode.',
  person_id LONG COMMENT 'The PERSON_ID of the PERSON for whom the episode is recorded. Foreign key to PERSON.person_id.',
  episode_concept_id LONG COMMENT 'The EPISODE_CONCEPT_ID represents the kind abstraction related to the disease phase, outcome or treatment. ETL convention: Choose a concept in the Episode domain that best represents the ongoing disease phase, outcome, or treatment. Please see [article] for cancers and [article] for non-cancers describing how these are defined. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Episode&page=1&pageSize=15&query=) Foreign key to CONCEPT.concept_id.',
  episode_start_date DATE COMMENT 'The date when the Episode begins. ETL convention: Please see [article] for how to define an Episode start date.',
  episode_start_datetime TIMESTAMP COMMENT 'The date and time when the Episode begins.',
  episode_end_date DATE COMMENT 'The date when the instance of the Episode is considered to have ended. ETL convention: Please see [article] for how to define an Episode end date.',
  episode_end_datetime TIMESTAMP COMMENT 'The date when the instance of the Episode is considered to have ended.',
  episode_parent_id LONG COMMENT 'Use this field to find the Episode that subsumes the given Episode record. This is used in the case that an Episode are nested into each other. ETL convention: If there are multiple nested levels to how Episodes are represented, the EPISODE_PARENT_ID can be used to record this relationship. Foreign key to EPISODE.episode_id.',
  episode_number LONG COMMENT 'For sequences of episodes, this is used to indicate the order the episodes occurred. For example, lines of treatment could be indicated here. ETL convention: Please see [article] for the details of how to count episodes.',
  episode_object_concept_id LONG COMMENT 'A Standard Concept representing the disease phase, outcome, or other abstraction of which the episode consists. For example, if the EPISODE_CONCEPT_ID is [treatment regimen](https://athena.ohdsi.org/search-terms/terms/32531) then the EPISODE_OBJECT_CONCEPT_ID should contain the chemotherapy regimen concept, like [Afatinib monotherapy](https://athena.ohdsi.org/search-terms/terms/35804392). ETL convention: Episode entries from the \'Disease Episode\' concept class should have an episode_object_concept_id that comes from the Condition domain. Episode entries from the \'Treatment Episode\' concept class should have an episode_object_concept_id that scome from the \'Procedure\' domain or \'Regimen\' concept class. Foreign key to CONCEPT.concept_id.',
  episode_type_concept_id LONG COMMENT 'This field can be used to determine the provenance of the Episode record, as in whether the episode was from an EHR system, insurance claim, registry, or other sources. ETL convention: Choose the EPISODE_TYPE_CONCEPT_ID that best represents the provenance of the record. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?domain=Type+Concept&standardConcept=Standard&page=1&pageSize=15&query=). A more detailed explanation of each Type Concept can be found on the [vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT). Foreign key to CONCEPT.concept_id.',
  episode_source_value STRING COMMENT 'The source code for the Episode as it appears in the source data. This code is mapped to a Standard Condition Concept in the Standardized Vocabularies and the original code is stored here for reference.',
  episode_source_concept_id LONG COMMENT 'A foreign key to a Episode Concept that refers to the code used in the source. ETL convention: Given that the Episodes are user-defined it is unlikely that there will be a Source Concept available. If that is the case then set this field to zero. Foreign key to CONCEPT.concept_id.'
) USING DELTA
CLUSTER BY (person_id)
COMMENT 'The EPISODE table aggregates lower-level clinical events (VISIT_OCCURRENCE, DRUG_EXPOSURE, PROCEDURE_OCCURRENCE, DEVICE_EXPOSURE) into a higher-level abstraction representing clinically and analytically relevant disease phases,outcomes and treatments. The EPISODE_EVENT table connects qualifying clinical events (VISIT_OCCURRENCE, DRUG_EXPOSURE, PROCEDURE_OCCURRENCE, DEVICE_EXPOSURE) to the appropriate EPISODE entry. For example cancers including their development over time, their treatment, and final resolution. Valid Episode Concepts belong to the \'Episode\' domain. For more information on how to populate this table, please see the [article](https://ohdsi.github.io/OncologyWG/model.html#episodes) on the Oncology Workgroup website. If your source data does not have all episodes that are relevant to the therapeutic area, write only those you can easily derive from the data. It is understood that that table is not currently expected to be comprehensive.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized derived elements',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#episode'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### EPISODE_EVENT
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#episode_event)

-- COMMAND ----------

CREATE OR REPLACE TABLE EPISODE_EVENT (
  episode_id LONG COMMENT 'Use this field to link the EPISODE_EVENT record to its EPISODE. ETL convention: Put the EPISODE_ID that subsumes the EPISODE_EVENT record here. Foreign key to EPISODE.episode_id.',
  event_id LONG COMMENT 'This field is the primary key of the linked record in the database. For example, if the Episode Event is a Condition Occurrence, then the CONDITION_OCCURRENCE_ID of the linked record goes in this field. ETL convention: Put the primary key of the linked record here.',
  episode_event_field_concept_id LONG COMMENT 'This field is the CONCEPT_ID that identifies which table the primary key of the linked record came from. ETL convention: Put the CONCEPT_ID that identifies which table and field the EVENT_ID came from. [Accepted Concepts](https://athena.ohdsi.org/search-terms/terms?vocabulary=CDM&conceptClass=Field&page=1&pageSize=15&query=) Foreign key to CONCEPT.concept_id.'
) USING DELTA
COMMENT 'The EPISODE_EVENT table connects qualifying clinical events (such as CONDITION_OCCURRENCE, DRUG_EXPOSURE, PROCEDURE_OCCURRENCE, MEASUREMENT) to the appropriate EPISODE entry. For example, linking the precise location of the metastasis (cancer modifier in MEASUREMENT) to the disease episode. This connecting table is used instead of the FACT_RELATIONSHIP table for linking low-level events to abstracted Episodes.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Standardized derived elements',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#episode_event',
  'omop.ohdsi.etl_conventions' = 'Some episodes may not have links to any underlying clinical events. For such episodes, the EPISODE_EVENT table is not populated.'
);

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
COMMENT 'The subject of a cohort can have multiple, discrete records in the cohort table per cohort_definition_id, subject_id, and non-overlapping time periods. The definition of the cohort is contained within the COHORT_DEFINITION table. It is listed as part of the RESULTS schema because it is a table that users of the database as well as tools such as ATLAS need to be able to write to. The CDM and Vocabulary tables are all read-only so it is suggested that the COHORT and COHORT_DEFINTION tables are kept in a separate schema to alleviate confusion.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Cohort tables',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#cohort',
  'omop.ohdsi.etl_conventions' = 'Cohorts typically include patients diagnosed with a specific condition, patients exposed to a particular drug, but can also be Providers who have performed a specific Procedure. Cohort records must have a Start Date and an End Date, but the End Date may be set to Start Date or could have an applied censor date using the Observation Period Start Date. Cohort records must contain a Subject Id, which can refer to the Person, Provider, Visit record or Care Site though they are most often Person Ids. The Cohort Definition will define the type of subject through the subject concept id. A subject can belong (or not belong) to a cohort at any moment in time. A subject can only have one record in the cohort table for any moment of time, i.e. it is not possible for a person to contain multiple records indicating cohort membership that are overlapping in time'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### COHORT_DEFINITION
-- MAGIC [OHDSI documentation](https://ohdsi.github.io/CommonDataModel/cdm54.html#cohort_definition)

-- COMMAND ----------

CREATE OR REPLACE TABLE COHORT_DEFINITION (
  cohort_definition_id LONG COMMENT 'This is the identifier given to the cohort, usually by the ATLAS application',
  cohort_definition_name STRING COMMENT 'A short description of the cohort',
  cohort_definition_description STRING COMMENT 'A complete description of the cohort.',
  definition_type_concept_id LONG COMMENT 'Type defining what kind of Cohort Definition the record represents and how the syntax may be executed. Foreign key to CONCEPT.concept_id.',
  cohort_definition_syntax STRING COMMENT 'Syntax or code to operationalize the Cohort Definition.',
  subject_concept_id LONG COMMENT 'This field contains a Concept that represents the domain of the subjects that are members of the cohort (e.g., Person, Provider, Visit). Foreign key to CONCEPT.concept_id.',
  cohort_initiation_date DATE COMMENT 'A date to indicate when the Cohort was initiated in the COHORT table.'
) USING DELTA
COMMENT 'The COHORT_DEFINITION table contains records defining a Cohort derived from the data through the associated description and syntax and upon instantiation (execution of the algorithm) placed into the COHORT table. Cohorts are a set of subjects that satisfy a given combination of inclusion criteria for a duration of time. The COHORT_DEFINITION table provides a standardized structure for maintaining the rules governing the inclusion of a subject into a cohort, and can store operational programming code to instantiate the cohort within the OMOP Common Data Model.'
TBLPROPERTIES (
  'omop.cdm_version' = '5.4',
  'omop.table_category' = 'Cohort tables',
  'omop.ohdsi_doc_url' = 'https://ohdsi.github.io/CommonDataModel/cdm54.html#cohort_definition'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Primary and foreign keys (informational)
-- MAGIC Unity Catalog informational constraints for the 27 primary keys and 176 foreign keys in the OHDSI specification. They are not enforced (except NOT NULL on primary key columns), but they document the join paths for SQL editors, BI tools, Genie and other AI tools.

-- COMMAND ----------

ALTER TABLE CARE_SITE ADD CONSTRAINT pk_care_site PRIMARY KEY (care_site_id);
ALTER TABLE CONCEPT ADD CONSTRAINT pk_concept PRIMARY KEY (concept_id);
ALTER TABLE CONCEPT_CLASS ADD CONSTRAINT pk_concept_class PRIMARY KEY (concept_class_id);
ALTER TABLE CONDITION_ERA ADD CONSTRAINT pk_condition_era PRIMARY KEY (condition_era_id);
ALTER TABLE CONDITION_OCCURRENCE ADD CONSTRAINT pk_condition_occurrence PRIMARY KEY (condition_occurrence_id);
ALTER TABLE COST ADD CONSTRAINT pk_cost PRIMARY KEY (cost_id);
ALTER TABLE DEVICE_EXPOSURE ADD CONSTRAINT pk_device_exposure PRIMARY KEY (device_exposure_id);
ALTER TABLE DOMAIN ADD CONSTRAINT pk_domain PRIMARY KEY (domain_id);
ALTER TABLE DOSE_ERA ADD CONSTRAINT pk_dose_era PRIMARY KEY (dose_era_id);
ALTER TABLE DRUG_ERA ADD CONSTRAINT pk_drug_era PRIMARY KEY (drug_era_id);
ALTER TABLE DRUG_EXPOSURE ADD CONSTRAINT pk_drug_exposure PRIMARY KEY (drug_exposure_id);
ALTER TABLE EPISODE ADD CONSTRAINT pk_episode PRIMARY KEY (episode_id);
ALTER TABLE LOCATION ADD CONSTRAINT pk_location PRIMARY KEY (location_id);
ALTER TABLE MEASUREMENT ADD CONSTRAINT pk_measurement PRIMARY KEY (measurement_id);
ALTER TABLE METADATA ADD CONSTRAINT pk_metadata PRIMARY KEY (metadata_id);
ALTER TABLE NOTE ADD CONSTRAINT pk_note PRIMARY KEY (note_id);
ALTER TABLE NOTE_NLP ADD CONSTRAINT pk_note_nlp PRIMARY KEY (note_nlp_id);
ALTER TABLE OBSERVATION ADD CONSTRAINT pk_observation PRIMARY KEY (observation_id);
ALTER TABLE OBSERVATION_PERIOD ADD CONSTRAINT pk_observation_period PRIMARY KEY (observation_period_id);
ALTER TABLE PAYER_PLAN_PERIOD ADD CONSTRAINT pk_payer_plan_period PRIMARY KEY (payer_plan_period_id);
ALTER TABLE PERSON ADD CONSTRAINT pk_person PRIMARY KEY (person_id);
ALTER TABLE PROCEDURE_OCCURRENCE ADD CONSTRAINT pk_procedure_occurrence PRIMARY KEY (procedure_occurrence_id);
ALTER TABLE PROVIDER ADD CONSTRAINT pk_provider PRIMARY KEY (provider_id);
ALTER TABLE RELATIONSHIP ADD CONSTRAINT pk_relationship PRIMARY KEY (relationship_id);
ALTER TABLE SPECIMEN ADD CONSTRAINT pk_specimen PRIMARY KEY (specimen_id);
ALTER TABLE VISIT_DETAIL ADD CONSTRAINT pk_visit_detail PRIMARY KEY (visit_detail_id);
ALTER TABLE VISIT_OCCURRENCE ADD CONSTRAINT pk_visit_occurrence PRIMARY KEY (visit_occurrence_id);

-- COMMAND ----------

ALTER TABLE PERSON ADD CONSTRAINT fk_person_gender_concept_id FOREIGN KEY (gender_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PERSON ADD CONSTRAINT fk_person_race_concept_id FOREIGN KEY (race_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PERSON ADD CONSTRAINT fk_person_ethnicity_concept_id FOREIGN KEY (ethnicity_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PERSON ADD CONSTRAINT fk_person_location_id FOREIGN KEY (location_id) REFERENCES LOCATION (location_id);
ALTER TABLE PERSON ADD CONSTRAINT fk_person_provider_id FOREIGN KEY (provider_id) REFERENCES PROVIDER (provider_id);
ALTER TABLE PERSON ADD CONSTRAINT fk_person_care_site_id FOREIGN KEY (care_site_id) REFERENCES CARE_SITE (care_site_id);
ALTER TABLE PERSON ADD CONSTRAINT fk_person_gender_source_concept_id FOREIGN KEY (gender_source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PERSON ADD CONSTRAINT fk_person_race_source_concept_id FOREIGN KEY (race_source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PERSON ADD CONSTRAINT fk_person_ethnicity_source_concept_id FOREIGN KEY (ethnicity_source_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE OBSERVATION_PERIOD ADD CONSTRAINT fk_observation_period_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE OBSERVATION_PERIOD ADD CONSTRAINT fk_observation_period_period_type_concept_id FOREIGN KEY (period_type_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE VISIT_OCCURRENCE ADD CONSTRAINT fk_visit_occurrence_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE VISIT_OCCURRENCE ADD CONSTRAINT fk_visit_occurrence_visit_concept_id FOREIGN KEY (visit_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE VISIT_OCCURRENCE ADD CONSTRAINT fk_visit_occurrence_visit_type_concept_id FOREIGN KEY (visit_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE VISIT_OCCURRENCE ADD CONSTRAINT fk_visit_occurrence_provider_id FOREIGN KEY (provider_id) REFERENCES PROVIDER (provider_id);
ALTER TABLE VISIT_OCCURRENCE ADD CONSTRAINT fk_visit_occurrence_care_site_id FOREIGN KEY (care_site_id) REFERENCES CARE_SITE (care_site_id);
ALTER TABLE VISIT_OCCURRENCE ADD CONSTRAINT fk_visit_occurrence_visit_source_concept_id FOREIGN KEY (visit_source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE VISIT_OCCURRENCE ADD CONSTRAINT fk_visit_occurrence_admitted_from_concept_id FOREIGN KEY (admitted_from_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE VISIT_OCCURRENCE ADD CONSTRAINT fk_visit_occurrence_discharged_to_concept_id FOREIGN KEY (discharged_to_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE VISIT_OCCURRENCE ADD CONSTRAINT fk_visit_occurrence_preceding_visit_occurrence_id FOREIGN KEY (preceding_visit_occurrence_id) REFERENCES VISIT_OCCURRENCE (visit_occurrence_id);

-- COMMAND ----------

ALTER TABLE VISIT_DETAIL ADD CONSTRAINT fk_visit_detail_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE VISIT_DETAIL ADD CONSTRAINT fk_visit_detail_visit_detail_concept_id FOREIGN KEY (visit_detail_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE VISIT_DETAIL ADD CONSTRAINT fk_visit_detail_visit_detail_type_concept_id FOREIGN KEY (visit_detail_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE VISIT_DETAIL ADD CONSTRAINT fk_visit_detail_provider_id FOREIGN KEY (provider_id) REFERENCES PROVIDER (provider_id);
ALTER TABLE VISIT_DETAIL ADD CONSTRAINT fk_visit_detail_care_site_id FOREIGN KEY (care_site_id) REFERENCES CARE_SITE (care_site_id);
ALTER TABLE VISIT_DETAIL ADD CONSTRAINT fk_visit_detail_visit_detail_source_concept_id FOREIGN KEY (visit_detail_source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE VISIT_DETAIL ADD CONSTRAINT fk_visit_detail_admitted_from_concept_id FOREIGN KEY (admitted_from_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE VISIT_DETAIL ADD CONSTRAINT fk_visit_detail_discharged_to_concept_id FOREIGN KEY (discharged_to_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE VISIT_DETAIL ADD CONSTRAINT fk_visit_detail_preceding_visit_detail_id FOREIGN KEY (preceding_visit_detail_id) REFERENCES VISIT_DETAIL (visit_detail_id);
ALTER TABLE VISIT_DETAIL ADD CONSTRAINT fk_visit_detail_parent_visit_detail_id FOREIGN KEY (parent_visit_detail_id) REFERENCES VISIT_DETAIL (visit_detail_id);
ALTER TABLE VISIT_DETAIL ADD CONSTRAINT fk_visit_detail_visit_occurrence_id FOREIGN KEY (visit_occurrence_id) REFERENCES VISIT_OCCURRENCE (visit_occurrence_id);

-- COMMAND ----------

ALTER TABLE CONDITION_OCCURRENCE ADD CONSTRAINT fk_condition_occurrence_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE CONDITION_OCCURRENCE ADD CONSTRAINT fk_condition_occurrence_condition_concept_id FOREIGN KEY (condition_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE CONDITION_OCCURRENCE ADD CONSTRAINT fk_condition_occurrence_condition_type_concept_id FOREIGN KEY (condition_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE CONDITION_OCCURRENCE ADD CONSTRAINT fk_condition_occurrence_condition_status_concept_id FOREIGN KEY (condition_status_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE CONDITION_OCCURRENCE ADD CONSTRAINT fk_condition_occurrence_provider_id FOREIGN KEY (provider_id) REFERENCES PROVIDER (provider_id);
ALTER TABLE CONDITION_OCCURRENCE ADD CONSTRAINT fk_condition_occurrence_visit_occurrence_id FOREIGN KEY (visit_occurrence_id) REFERENCES VISIT_OCCURRENCE (visit_occurrence_id);
ALTER TABLE CONDITION_OCCURRENCE ADD CONSTRAINT fk_condition_occurrence_visit_detail_id FOREIGN KEY (visit_detail_id) REFERENCES VISIT_DETAIL (visit_detail_id);
ALTER TABLE CONDITION_OCCURRENCE ADD CONSTRAINT fk_condition_occurrence_condition_source_concept_id FOREIGN KEY (condition_source_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE DRUG_EXPOSURE ADD CONSTRAINT fk_drug_exposure_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE DRUG_EXPOSURE ADD CONSTRAINT fk_drug_exposure_drug_concept_id FOREIGN KEY (drug_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DRUG_EXPOSURE ADD CONSTRAINT fk_drug_exposure_drug_type_concept_id FOREIGN KEY (drug_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DRUG_EXPOSURE ADD CONSTRAINT fk_drug_exposure_route_concept_id FOREIGN KEY (route_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DRUG_EXPOSURE ADD CONSTRAINT fk_drug_exposure_provider_id FOREIGN KEY (provider_id) REFERENCES PROVIDER (provider_id);
ALTER TABLE DRUG_EXPOSURE ADD CONSTRAINT fk_drug_exposure_visit_occurrence_id FOREIGN KEY (visit_occurrence_id) REFERENCES VISIT_OCCURRENCE (visit_occurrence_id);
ALTER TABLE DRUG_EXPOSURE ADD CONSTRAINT fk_drug_exposure_visit_detail_id FOREIGN KEY (visit_detail_id) REFERENCES VISIT_DETAIL (visit_detail_id);
ALTER TABLE DRUG_EXPOSURE ADD CONSTRAINT fk_drug_exposure_drug_source_concept_id FOREIGN KEY (drug_source_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE PROCEDURE_OCCURRENCE ADD CONSTRAINT fk_procedure_occurrence_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE PROCEDURE_OCCURRENCE ADD CONSTRAINT fk_procedure_occurrence_procedure_concept_id FOREIGN KEY (procedure_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PROCEDURE_OCCURRENCE ADD CONSTRAINT fk_procedure_occurrence_procedure_type_concept_id FOREIGN KEY (procedure_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PROCEDURE_OCCURRENCE ADD CONSTRAINT fk_procedure_occurrence_modifier_concept_id FOREIGN KEY (modifier_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PROCEDURE_OCCURRENCE ADD CONSTRAINT fk_procedure_occurrence_provider_id FOREIGN KEY (provider_id) REFERENCES PROVIDER (provider_id);
ALTER TABLE PROCEDURE_OCCURRENCE ADD CONSTRAINT fk_procedure_occurrence_visit_occurrence_id FOREIGN KEY (visit_occurrence_id) REFERENCES VISIT_OCCURRENCE (visit_occurrence_id);
ALTER TABLE PROCEDURE_OCCURRENCE ADD CONSTRAINT fk_procedure_occurrence_visit_detail_id FOREIGN KEY (visit_detail_id) REFERENCES VISIT_DETAIL (visit_detail_id);
ALTER TABLE PROCEDURE_OCCURRENCE ADD CONSTRAINT fk_procedure_occurrence_procedure_source_concept_id FOREIGN KEY (procedure_source_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE DEVICE_EXPOSURE ADD CONSTRAINT fk_device_exposure_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE DEVICE_EXPOSURE ADD CONSTRAINT fk_device_exposure_device_concept_id FOREIGN KEY (device_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DEVICE_EXPOSURE ADD CONSTRAINT fk_device_exposure_device_type_concept_id FOREIGN KEY (device_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DEVICE_EXPOSURE ADD CONSTRAINT fk_device_exposure_provider_id FOREIGN KEY (provider_id) REFERENCES PROVIDER (provider_id);
ALTER TABLE DEVICE_EXPOSURE ADD CONSTRAINT fk_device_exposure_visit_occurrence_id FOREIGN KEY (visit_occurrence_id) REFERENCES VISIT_OCCURRENCE (visit_occurrence_id);
ALTER TABLE DEVICE_EXPOSURE ADD CONSTRAINT fk_device_exposure_visit_detail_id FOREIGN KEY (visit_detail_id) REFERENCES VISIT_DETAIL (visit_detail_id);
ALTER TABLE DEVICE_EXPOSURE ADD CONSTRAINT fk_device_exposure_device_source_concept_id FOREIGN KEY (device_source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DEVICE_EXPOSURE ADD CONSTRAINT fk_device_exposure_unit_concept_id FOREIGN KEY (unit_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DEVICE_EXPOSURE ADD CONSTRAINT fk_device_exposure_unit_source_concept_id FOREIGN KEY (unit_source_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE MEASUREMENT ADD CONSTRAINT fk_measurement_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE MEASUREMENT ADD CONSTRAINT fk_measurement_measurement_concept_id FOREIGN KEY (measurement_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE MEASUREMENT ADD CONSTRAINT fk_measurement_measurement_type_concept_id FOREIGN KEY (measurement_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE MEASUREMENT ADD CONSTRAINT fk_measurement_operator_concept_id FOREIGN KEY (operator_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE MEASUREMENT ADD CONSTRAINT fk_measurement_value_as_concept_id FOREIGN KEY (value_as_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE MEASUREMENT ADD CONSTRAINT fk_measurement_unit_concept_id FOREIGN KEY (unit_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE MEASUREMENT ADD CONSTRAINT fk_measurement_provider_id FOREIGN KEY (provider_id) REFERENCES PROVIDER (provider_id);
ALTER TABLE MEASUREMENT ADD CONSTRAINT fk_measurement_visit_occurrence_id FOREIGN KEY (visit_occurrence_id) REFERENCES VISIT_OCCURRENCE (visit_occurrence_id);
ALTER TABLE MEASUREMENT ADD CONSTRAINT fk_measurement_visit_detail_id FOREIGN KEY (visit_detail_id) REFERENCES VISIT_DETAIL (visit_detail_id);
ALTER TABLE MEASUREMENT ADD CONSTRAINT fk_measurement_measurement_source_concept_id FOREIGN KEY (measurement_source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE MEASUREMENT ADD CONSTRAINT fk_measurement_unit_source_concept_id FOREIGN KEY (unit_source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE MEASUREMENT ADD CONSTRAINT fk_measurement_meas_event_field_concept_id FOREIGN KEY (meas_event_field_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE OBSERVATION ADD CONSTRAINT fk_observation_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE OBSERVATION ADD CONSTRAINT fk_observation_observation_concept_id FOREIGN KEY (observation_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE OBSERVATION ADD CONSTRAINT fk_observation_observation_type_concept_id FOREIGN KEY (observation_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE OBSERVATION ADD CONSTRAINT fk_observation_value_as_concept_id FOREIGN KEY (value_as_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE OBSERVATION ADD CONSTRAINT fk_observation_qualifier_concept_id FOREIGN KEY (qualifier_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE OBSERVATION ADD CONSTRAINT fk_observation_unit_concept_id FOREIGN KEY (unit_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE OBSERVATION ADD CONSTRAINT fk_observation_provider_id FOREIGN KEY (provider_id) REFERENCES PROVIDER (provider_id);
ALTER TABLE OBSERVATION ADD CONSTRAINT fk_observation_visit_occurrence_id FOREIGN KEY (visit_occurrence_id) REFERENCES VISIT_OCCURRENCE (visit_occurrence_id);
ALTER TABLE OBSERVATION ADD CONSTRAINT fk_observation_visit_detail_id FOREIGN KEY (visit_detail_id) REFERENCES VISIT_DETAIL (visit_detail_id);
ALTER TABLE OBSERVATION ADD CONSTRAINT fk_observation_observation_source_concept_id FOREIGN KEY (observation_source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE OBSERVATION ADD CONSTRAINT fk_observation_obs_event_field_concept_id FOREIGN KEY (obs_event_field_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE DEATH ADD CONSTRAINT fk_death_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE DEATH ADD CONSTRAINT fk_death_death_type_concept_id FOREIGN KEY (death_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DEATH ADD CONSTRAINT fk_death_cause_concept_id FOREIGN KEY (cause_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DEATH ADD CONSTRAINT fk_death_cause_source_concept_id FOREIGN KEY (cause_source_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE NOTE ADD CONSTRAINT fk_note_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE NOTE ADD CONSTRAINT fk_note_note_type_concept_id FOREIGN KEY (note_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE NOTE ADD CONSTRAINT fk_note_note_class_concept_id FOREIGN KEY (note_class_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE NOTE ADD CONSTRAINT fk_note_encoding_concept_id FOREIGN KEY (encoding_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE NOTE ADD CONSTRAINT fk_note_language_concept_id FOREIGN KEY (language_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE NOTE ADD CONSTRAINT fk_note_provider_id FOREIGN KEY (provider_id) REFERENCES PROVIDER (provider_id);
ALTER TABLE NOTE ADD CONSTRAINT fk_note_visit_occurrence_id FOREIGN KEY (visit_occurrence_id) REFERENCES VISIT_OCCURRENCE (visit_occurrence_id);
ALTER TABLE NOTE ADD CONSTRAINT fk_note_visit_detail_id FOREIGN KEY (visit_detail_id) REFERENCES VISIT_DETAIL (visit_detail_id);
ALTER TABLE NOTE ADD CONSTRAINT fk_note_note_event_field_concept_id FOREIGN KEY (note_event_field_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE NOTE_NLP ADD CONSTRAINT fk_note_nlp_note_id FOREIGN KEY (note_id) REFERENCES NOTE (note_id);
ALTER TABLE NOTE_NLP ADD CONSTRAINT fk_note_nlp_section_concept_id FOREIGN KEY (section_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE NOTE_NLP ADD CONSTRAINT fk_note_nlp_note_nlp_concept_id FOREIGN KEY (note_nlp_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE NOTE_NLP ADD CONSTRAINT fk_note_nlp_note_nlp_source_concept_id FOREIGN KEY (note_nlp_source_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE SPECIMEN ADD CONSTRAINT fk_specimen_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE SPECIMEN ADD CONSTRAINT fk_specimen_specimen_concept_id FOREIGN KEY (specimen_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE SPECIMEN ADD CONSTRAINT fk_specimen_specimen_type_concept_id FOREIGN KEY (specimen_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE SPECIMEN ADD CONSTRAINT fk_specimen_unit_concept_id FOREIGN KEY (unit_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE SPECIMEN ADD CONSTRAINT fk_specimen_anatomic_site_concept_id FOREIGN KEY (anatomic_site_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE SPECIMEN ADD CONSTRAINT fk_specimen_disease_status_concept_id FOREIGN KEY (disease_status_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE FACT_RELATIONSHIP ADD CONSTRAINT fk_fact_relationship_domain_concept_id_1 FOREIGN KEY (domain_concept_id_1) REFERENCES CONCEPT (concept_id);
ALTER TABLE FACT_RELATIONSHIP ADD CONSTRAINT fk_fact_relationship_domain_concept_id_2 FOREIGN KEY (domain_concept_id_2) REFERENCES CONCEPT (concept_id);
ALTER TABLE FACT_RELATIONSHIP ADD CONSTRAINT fk_fact_relationship_relationship_concept_id FOREIGN KEY (relationship_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE LOCATION ADD CONSTRAINT fk_location_country_concept_id FOREIGN KEY (country_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE CARE_SITE ADD CONSTRAINT fk_care_site_place_of_service_concept_id FOREIGN KEY (place_of_service_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE CARE_SITE ADD CONSTRAINT fk_care_site_location_id FOREIGN KEY (location_id) REFERENCES LOCATION (location_id);

-- COMMAND ----------

ALTER TABLE PROVIDER ADD CONSTRAINT fk_provider_specialty_concept_id FOREIGN KEY (specialty_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PROVIDER ADD CONSTRAINT fk_provider_care_site_id FOREIGN KEY (care_site_id) REFERENCES CARE_SITE (care_site_id);
ALTER TABLE PROVIDER ADD CONSTRAINT fk_provider_gender_concept_id FOREIGN KEY (gender_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PROVIDER ADD CONSTRAINT fk_provider_specialty_source_concept_id FOREIGN KEY (specialty_source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PROVIDER ADD CONSTRAINT fk_provider_gender_source_concept_id FOREIGN KEY (gender_source_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE PAYER_PLAN_PERIOD ADD CONSTRAINT fk_payer_plan_period_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE PAYER_PLAN_PERIOD ADD CONSTRAINT fk_payer_plan_period_payer_concept_id FOREIGN KEY (payer_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PAYER_PLAN_PERIOD ADD CONSTRAINT fk_payer_plan_period_payer_source_concept_id FOREIGN KEY (payer_source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PAYER_PLAN_PERIOD ADD CONSTRAINT fk_payer_plan_period_plan_concept_id FOREIGN KEY (plan_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PAYER_PLAN_PERIOD ADD CONSTRAINT fk_payer_plan_period_plan_source_concept_id FOREIGN KEY (plan_source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PAYER_PLAN_PERIOD ADD CONSTRAINT fk_payer_plan_period_sponsor_concept_id FOREIGN KEY (sponsor_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PAYER_PLAN_PERIOD ADD CONSTRAINT fk_payer_plan_period_sponsor_source_concept_id FOREIGN KEY (sponsor_source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PAYER_PLAN_PERIOD ADD CONSTRAINT fk_payer_plan_period_stop_reason_concept_id FOREIGN KEY (stop_reason_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE PAYER_PLAN_PERIOD ADD CONSTRAINT fk_payer_plan_period_stop_reason_source_concept_id FOREIGN KEY (stop_reason_source_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE COST ADD CONSTRAINT fk_cost_cost_domain_id FOREIGN KEY (cost_domain_id) REFERENCES DOMAIN (domain_id);
ALTER TABLE COST ADD CONSTRAINT fk_cost_cost_type_concept_id FOREIGN KEY (cost_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE COST ADD CONSTRAINT fk_cost_currency_concept_id FOREIGN KEY (currency_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE COST ADD CONSTRAINT fk_cost_revenue_code_concept_id FOREIGN KEY (revenue_code_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE COST ADD CONSTRAINT fk_cost_drg_concept_id FOREIGN KEY (drg_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE DRUG_ERA ADD CONSTRAINT fk_drug_era_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE DRUG_ERA ADD CONSTRAINT fk_drug_era_drug_concept_id FOREIGN KEY (drug_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE DOSE_ERA ADD CONSTRAINT fk_dose_era_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE DOSE_ERA ADD CONSTRAINT fk_dose_era_drug_concept_id FOREIGN KEY (drug_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DOSE_ERA ADD CONSTRAINT fk_dose_era_unit_concept_id FOREIGN KEY (unit_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE CONDITION_ERA ADD CONSTRAINT fk_condition_era_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE CONDITION_ERA ADD CONSTRAINT fk_condition_era_condition_concept_id FOREIGN KEY (condition_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE EPISODE ADD CONSTRAINT fk_episode_person_id FOREIGN KEY (person_id) REFERENCES PERSON (person_id);
ALTER TABLE EPISODE ADD CONSTRAINT fk_episode_episode_concept_id FOREIGN KEY (episode_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE EPISODE ADD CONSTRAINT fk_episode_episode_parent_id FOREIGN KEY (episode_parent_id) REFERENCES EPISODE (episode_id);
ALTER TABLE EPISODE ADD CONSTRAINT fk_episode_episode_object_concept_id FOREIGN KEY (episode_object_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE EPISODE ADD CONSTRAINT fk_episode_episode_type_concept_id FOREIGN KEY (episode_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE EPISODE ADD CONSTRAINT fk_episode_episode_source_concept_id FOREIGN KEY (episode_source_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE EPISODE_EVENT ADD CONSTRAINT fk_episode_event_episode_id FOREIGN KEY (episode_id) REFERENCES EPISODE (episode_id);
ALTER TABLE EPISODE_EVENT ADD CONSTRAINT fk_episode_event_episode_event_field_concept_id FOREIGN KEY (episode_event_field_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE METADATA ADD CONSTRAINT fk_metadata_metadata_concept_id FOREIGN KEY (metadata_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE METADATA ADD CONSTRAINT fk_metadata_metadata_type_concept_id FOREIGN KEY (metadata_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE METADATA ADD CONSTRAINT fk_metadata_value_as_concept_id FOREIGN KEY (value_as_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE CDM_SOURCE ADD CONSTRAINT fk_cdm_source_cdm_version_concept_id FOREIGN KEY (cdm_version_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE CONCEPT ADD CONSTRAINT fk_concept_domain_id FOREIGN KEY (domain_id) REFERENCES DOMAIN (domain_id);
ALTER TABLE CONCEPT ADD CONSTRAINT fk_concept_concept_class_id FOREIGN KEY (concept_class_id) REFERENCES CONCEPT_CLASS (concept_class_id);

-- COMMAND ----------

ALTER TABLE VOCABULARY ADD CONSTRAINT fk_vocabulary_vocabulary_concept_id FOREIGN KEY (vocabulary_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE DOMAIN ADD CONSTRAINT fk_domain_domain_concept_id FOREIGN KEY (domain_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE CONCEPT_CLASS ADD CONSTRAINT fk_concept_class_concept_class_concept_id FOREIGN KEY (concept_class_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE CONCEPT_RELATIONSHIP ADD CONSTRAINT fk_concept_relationship_concept_id_1 FOREIGN KEY (concept_id_1) REFERENCES CONCEPT (concept_id);
ALTER TABLE CONCEPT_RELATIONSHIP ADD CONSTRAINT fk_concept_relationship_concept_id_2 FOREIGN KEY (concept_id_2) REFERENCES CONCEPT (concept_id);
ALTER TABLE CONCEPT_RELATIONSHIP ADD CONSTRAINT fk_concept_relationship_relationship_id FOREIGN KEY (relationship_id) REFERENCES RELATIONSHIP (relationship_id);

-- COMMAND ----------

ALTER TABLE RELATIONSHIP ADD CONSTRAINT fk_relationship_relationship_concept_id FOREIGN KEY (relationship_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE CONCEPT_SYNONYM ADD CONSTRAINT fk_concept_synonym_concept_id FOREIGN KEY (concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE CONCEPT_SYNONYM ADD CONSTRAINT fk_concept_synonym_language_concept_id FOREIGN KEY (language_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE CONCEPT_ANCESTOR ADD CONSTRAINT fk_concept_ancestor_ancestor_concept_id FOREIGN KEY (ancestor_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE CONCEPT_ANCESTOR ADD CONSTRAINT fk_concept_ancestor_descendant_concept_id FOREIGN KEY (descendant_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE SOURCE_TO_CONCEPT_MAP ADD CONSTRAINT fk_source_to_concept_map_source_concept_id FOREIGN KEY (source_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE SOURCE_TO_CONCEPT_MAP ADD CONSTRAINT fk_source_to_concept_map_target_concept_id FOREIGN KEY (target_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE DRUG_STRENGTH ADD CONSTRAINT fk_drug_strength_drug_concept_id FOREIGN KEY (drug_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DRUG_STRENGTH ADD CONSTRAINT fk_drug_strength_ingredient_concept_id FOREIGN KEY (ingredient_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DRUG_STRENGTH ADD CONSTRAINT fk_drug_strength_amount_unit_concept_id FOREIGN KEY (amount_unit_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DRUG_STRENGTH ADD CONSTRAINT fk_drug_strength_numerator_unit_concept_id FOREIGN KEY (numerator_unit_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE DRUG_STRENGTH ADD CONSTRAINT fk_drug_strength_denominator_unit_concept_id FOREIGN KEY (denominator_unit_concept_id) REFERENCES CONCEPT (concept_id);

-- COMMAND ----------

ALTER TABLE COHORT_DEFINITION ADD CONSTRAINT fk_cohort_definition_definition_type_concept_id FOREIGN KEY (definition_type_concept_id) REFERENCES CONCEPT (concept_id);
ALTER TABLE COHORT_DEFINITION ADD CONSTRAINT fk_cohort_definition_subject_concept_id FOREIGN KEY (subject_concept_id) REFERENCES CONCEPT (concept_id);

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
