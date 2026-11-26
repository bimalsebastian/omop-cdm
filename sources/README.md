# Sources: onboarding a feed

A feed is three files. Nothing else in the repo changes.

| File | Says | Used by |
|---|---|---|
| `meta/source_dictionaries/<source>.json` | how to read the files (encoding, delimiter, landing folder, snapshot or append) and what every column is (name, type, date formats, normalisers, PHI risk, OMOP target) | `15-ingest-from-dictionary`, `9-omop54-metadata-context`, `40-privacy-enforcement` (through the tags) |
| `sources/<source>/stage.sql` | what each source record means in OMOP terms: person, observation period, visit, events | `20-omop54-load` |
| `meta/source_profiles/<source>.json` | ties the two together and adds provenance (what was done to fill each CDM table) and optional Genie instructions | every pipeline step |

Then add a job (copy `omop_japan_claims_example` in `databricks.yml`) with the feed's schemas and profile.

## The stage SQL contract

`20-omop54-load` exposes each bronze table of the dictionary as a temporary view `src_<table>` (for an
`append` feed, only the latest delivery), replaces the placeholders `{cdm}`, `{meta}`, `{stage}` and
`{bronze}` with the fully qualified schema names, and runs the file statement by statement. The file may
only create temporary views. The machine-readable contract is [`contract.json`](contract.json); both the
loader (at run time) and `tests/check_cdm_conformance.py` (in CI) check it.

| View | Required | One row per | Required columns |
|---|---|---|---|
| `stage_person` | yes | person | `person_source_key`, `gender_concept_id`, `year_of_birth`, `race_concept_id`, `ethnicity_concept_id`; any other PERSON column name is passed through |
| `stage_observation_period` | yes | observation period | `person_source_key`, `observation_period_start_date`, `observation_period_end_date`, `period_type_concept_id` |
| `stage_visit` | yes | visit | `visit_source_key`, `person_source_key`, `visit_concept_id`, `visit_start_date`, `visit_type_concept_id`; other VISIT_OCCURRENCE column names are passed through |
| `stage_events_<name>` | at least one | clinical event | see below |
| `stage_death` | no | death | `person_source_key`, `death_date` (+ `death_datetime`, `death_type_concept_id`, `cause_*`) |
| `stage_source_to_concept_map` | no | source-derived mapping | `SOURCE_TO_CONCEPT_MAP` columns |
| `stage_cdm_source` | no | 1 row | `CDM_SOURCE` descriptive columns |

### Event views

Every `stage_events_*` view describes events **without deciding the CDM table**. Required:
`event_source_key` (unique within the source table), `person_source_key`, `source_table`, `source_code`,
`source_vocabulary_id`, `default_domain`, `start_date`, `type_concept_id`. Optional: `visit_source_key`,
`source_value`, `source_description`, `start_datetime`, `end_date`, `end_datetime`, `verbatim_end_date`,
values (`value_as_number`, `value_as_string`, `value_source_value`, `unit_source_value`, `operator_concept_id`,
`range_low`, `range_high`), drug fields (`quantity`, `days_supply`, `refills`, `sig`, `route_source_value`,
`lot_number`, `dose_unit_source_value`, `stop_reason`), `unique_device_id`, `condition_status_concept_id`,
`condition_status_source_value`, `modifier_source_value`, `qualifier_source_value`.

The loader then, for every distinct `(source_vocabulary_id, source_code)`:

1. uses `SOURCE_TO_CONCEPT_MAP` if the code is there (SME-approved mappings first, then `stage_source_to_concept_map`);
2. otherwise looks the code up in `CONCEPT` and follows `Maps to` (one code can map to several standard concepts: each becomes a row) and `Maps to value`;
3. otherwise keeps the event with concept 0 in its `default_domain`, and lists the code in the mapping worklist.

Each event goes to the CDM table of its standard concept's domain (`meta/stem_routing.json`); the columns
it fills there are also in that file. A local code system that is not in the OHDSI vocabulary (a vendor drug
code, a claims disease-name code) is simply a `source_vocabulary_id` of your choosing: its mappings come from
`SOURCE_TO_CONCEPT_MAP`.

## Ids

`person_id` and `visit_occurrence_id` come from persistent key maps in the metadata schema
(`person_key_map`, `visit_key_map`): a source key gets an id once and keeps it across incremental loads
and full rebuilds. Event ids are a hash of the source, the event key, the target table and the mapping
ordinal, so an unchanged event keeps its id, and a re-mapped event that stays in the same table keeps it
too. The loader fails if two events would get the same id.

## Examples

- [`synthea/stage.sql`](synthea/stage.sql): EHR export; one visit per encounter; conditions, procedures,
  medications, immunizations, observations, devices and allergies.
- [`japan_claims/stage.sql`](japan_claims/stage.sql): Japanese claims (OHDSI JMDC conventions); suspected
  diagnoses excluded; diagnoses without ICD-10 keep the claim disease-name code; vendor drug codes mapped
  through ATC.
