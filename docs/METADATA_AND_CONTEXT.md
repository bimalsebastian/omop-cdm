# ETL-contributed metadata and context

An OMOP CDM is only as useful to analysts, Genie and other AI tools as the context that travels with it. Loading rows into the 39 CDM tables is not enough. A consumer, human or model, also needs to know:

1. **What** a table and column mean: definition, grain, units, codes.
2. **How** they were populated: source, mapping logic, conventions.
3. **How far to trust** them: freshness, completeness, mapping coverage, quality status.
4. **How they connect**: keys and join paths.
5. **How to use them** correctly: certified measures, worked examples, sensitivity.

This accelerator treats producing that context as part of the ETL, not a documentation task afterwards. The pipeline writes it into Unity Catalog on every run, so it is always current and can be consumed by Genie, AI/BI, Catalog Explorer, attribute-based access control, and any enterprise context layer that reads Unity Catalog.

## Mechanisms evaluated

| # | Mechanism | Context it carries | Who consumes it | In this repo | Notes |
|---|---|---|---|---|---|
| 1 | **Table and column comments** from the OHDSI specification | What (definition, user guidance), how (OHDSI ETL convention), join target | Genie, Databricks Assistant, Catalog Explorer, BI tools, any LLM reading UC | Yes (`tools/generate_cdm_ddl.py`). 39 tables; 408 of 432 columns | Generated from the spec, so it stays aligned when moving to a new CDM version |
| 2 | **Primary and foreign keys** (UC informational constraints) | Join paths, entity relationships | Genie (join inference), SQL editor, BI tools, ERD in Catalog Explorer | Yes. 27 PK, 176 FK | Not enforced except NOT NULL on PK columns |
| 3 | **Table properties** `omop.*` | Machine-readable provenance, version, stats, mapping coverage, DQ status | APIs, context-layer indexers, agents, governance tooling | Yes. Static (`omop.cdm_version`, category, OHDSI doc URL, ETL conventions) in the DDL; run-time (`omop.etl.*`, `omop.stats.*`, `omop.mapping.*`, `omop.dq.*`) in `9-omop54-metadata-context` | Key-value, easy to read via `SHOW TBLPROPERTIES` or the UC API |
| 4 | **Run-time "In this catalog" note** appended to table comments | Provenance, row and person counts, date range, % mapped, DQ result, data origin, in plain language | Genie and LLMs (they read comments, not properties) | Yes (notebook 9) | Rewritten on every run; the OHDSI definition is kept in front |
| 5 | **Tags** (table and column) | Classification (CDM version, category, OMOP domain, populated, data origin), column role (key, standard concept, source value), PHI risk | Search and discovery, ABAC masking and row filters, governance reviews, AI tools telling keys from codes | Yes (notebook 9). For example, `omop_phi_risk = identifier` on `person_source_value` | Keys are namespaced (`omop_*`) and mapped in one `TAG_KEYS` dictionary. On the test workspace a governed tag policy on `source_system` rejected free-form values, which is what an enterprise tag taxonomy does. Map the logical keys to your governed tags. `40-privacy-enforcement` turns `omop_phi_risk` into column masks (#20) |
| 6 | **Lineage** (Unity Catalog) | Table and column lineage from bronze to CDM, notebooks that wrote them | Impact analysis, audit, context layer | Automatic. All reads and writes go through UC; no code needed | Complements the declared provenance in #3 and #4 |
| 7 | **Data dictionary table** `meta.cdm_data_dictionary` | Spec plus profile for every column: guidance, ETL convention, keys, role, PHI risk, fill rate, distinct values | Knowledge stores and RAG, enterprise search, Genie, data stewards | Yes (notebook 9) | A single queryable artefact for an enterprise context layer to ingest |
| 8 | **Mapping coverage** `meta.source_code_mapping_coverage` | Share of source records with a standard concept, per source table and vocabulary | Trust signal for analysts and Genie; factory KPI | Yes (`20-omop54-load`, from the STEM table). Also written to each target CDM table as `omop.mapping.source_coverage_pct` and in its comment (notebook 9) | The generic loader keeps unmapped events with concept 0 in their expected domain, so the CDM coverage and the source coverage are the same number. (The original Synthea ETL dropped them: 12% of Synthea condition records had no standard concept in the sample vocabulary and silently disappeared) |
| 9 | **Mapping worklist** `meta.unmapped_source_codes` | Distinct unmapped source codes with record and person counts (small cells suppressed) | SME mapping review loop (Detect, Review, Approve, Commit), dashboards | Yes (`20-omop54-load`), with the expected domain and an example source value | Feeds `30-mapping-candidates` and the mapping review app (#19); released mappings reach `SOURCE_TO_CONCEPT_MAP` and coverage rises on the next run |
| 10 | **Profile history** `meta.table_profile` | Volume, persons, date range, coverage and DQ status per table per run | Monitoring, freshness questions ("when was this last loaded?") | Yes (notebook 9) | One row per table per run |
| 11 | **Data quality results** (DQX) | Pass and fail per OHDSI DQD check category, quarantine rows | Release gate, stewards; status propagated into #3 and #4 | Yes (`8-omop54-data-quality`: 402 row-level DQX checks and 52 dataset-level checks, all generated from the spec) | `fail_on_error=true` blocks release on error-level failures |
| 12 | **Source dictionary** (vendor data dictionary) | Source column meaning, PHI risk and the OMOP field each source column maps to | Engineers, stewards, Genie over bronze, privacy review | Yes (`meta/source_dictionaries/*.json`). The same file drives the ingest (`15-ingest-from-dictionary`: encoding, header renames, types, normalisers) | For a vendor feed, load the vendor's data dictionary into the same JSON shape |
| 13 | **Working-table hygiene** | Marks ETL helper tables as "not part of the CDM" | Genie and people browsing the schema | Yes (notebook 9) | Prevents Genie from answering from intermediate tables |
| 14 | **Metric views** (UC business semantics) | Certified measures and dimensions with synonyms (patients, condition prevalence, mapping coverage) | Genie, AI/BI dashboards, SQL | Yes (notebook 9), three metric views | Defining measures once avoids every consumer re-deriving "patients with X" |
| 15 | **Genie space** | Curated tables and metric views, join specs from the OHDSI FKs, OMOP instructions and example SQL | Business and research users | Yes (`10-omop54-genie-space`) | Uses #1 to #14; this is where the context pays off |
| 16 | AI-generated descriptions (UC AI-generated comments or `ai_query`) | Draft descriptions for undocumented source columns | Engineers and stewards (human review) | Not by default | Useful for vendor feeds without a data dictionary. Keep it human-reviewed, and note that some organisations gate foundation model access (for example, routing model calls through an API gateway). Treat it as an optional, reviewed suggestion step |
| 17 | Declarative pipelines (Lakeflow) | Comments, properties and expectations declared in pipeline code; expectation metrics in the event log | Same consumers as #1, #3 and #11 | Recommended next step | When the ETL moves to Lakeflow Declarative Pipelines, #1, #3 and #11 can be declared on each table definition |
| 18 | Delta commit metadata (`userMetadata`) | Run id on each write in table history | Audit | Not implemented | Covered by #3 (`omop.etl.run_id`) and lineage |
| 19 | **Mapping candidates, decisions and releases** `meta.mapping_candidates`, `mapping_decisions`, `approved_mappings`, `mapping_releases` | Proposed standard concepts per unmapped code (lexical and LLM-suggested terms, grounded in the vocabulary), who proposed and who approved each mapping, and which release a CDM was built with | SMEs (review app), auditors, the loader | Yes (`30`, `apps/mapping_review`, `31`) | Separation of duties: the approver must differ from the proposer, checked in the app and again at release. The release records the Delta version of `approved_mappings`, so any CDM build can be traced to its mappings |
| 20 | **Column masks from PHI tags** | Enforcement of #5: hashed identifiers, year-truncated dates, redacted free text for users outside the PHI group | Every consumer, including Genie | Yes (`40-privacy-enforcement`) | Re-applied on every run, because a rebuild recreates the tables; covers the CDM, the key maps and bronze |
| 21 | **Ingest log and load reconciliation** `meta.ingest_log`, `meta.load_reconciliation` | Schema drift, parse failures, rejected rows; staged versus loaded rows, rows dropped and why, merge counts | Engineers, stewards, the release decision | Yes (`15`, `20`) | Every staged row is accounted for |

## What the pipeline produces on each run

1. `15-ingest-from-dictionary`: bronze tables documented by the source dictionary, and the ingest log.
2. `2-omop54-cdm-setup` (static context from the spec, rebuild only): comments, keys, clustering, `omop.*` properties.
3. `20-omop54-load`: persistent key maps, the STEM table, mapping coverage, the worklist and the load reconciliation; `22-omop54-derive-eras` for the persons whose events changed.
4. `8-omop54-data-quality`: DQX checks (OHDSI DQD categories) and results.
5. `9-omop54-metadata-context` (run-time context):
   - provenance, statistics and DQ status as table properties and in table comments
   - table and column tags (classification, role, PHI risk)
   - source dictionary applied to bronze (meaning, PHI risk, OMOP mapping per source column)
   - `cdm_data_dictionary`, `table_profile`; coverage written back to the CDM tables
   - metric views
   - labels on ETL working tables
6. `40-privacy-enforcement`: column masks from the PHI tags.
7. `10-omop54-genie-space`: a Genie space that uses all of the above.
8. `30-mapping-candidates`: candidate concepts for the worklist, for review in the app.

## Using this for a mapping factory

Everything source-specific lives in three files (see [`sources/README.md`](../sources/README.md)): the **source dictionary** (how to read the feed and what each column is), the **stage SQL** (what each record means in OMOP terms) and the **source profile** (provenance of each CDM table and optional Genie instructions). The ingest, loader, metadata, privacy and Genie notebooks read them, so the same notebooks build and document a Synthea CDM and a Japanese claims CDM. The Japanese example also shows that the context keeps the source language: Japanese headers are named in the bronze column comments, and Japanese disease and drug names appear in the source values and in the mapping worklist.


The same mechanisms apply to each new vendor feed (claims, EHR or registry):

- **Per source:** load the vendor data dictionary as a source dictionary (#12), and record the mapping specification per target table in the provenance registry (#3, #4).
- **Per run:** the ingest log and reconciliation (#21), profiles (#7, #10), coverage and worklist (#8, #9), the DQ gate (#11) and the masks (#20) are produced automatically. The worklist feeds the review loop (#19), and a mapping release raises coverage on the next incremental run.
- **Per release:** the CDM version is a parameter of the DDL and DQ generators, so a move to CDM v5.5 regenerates comments, keys and checks from the new spec.
- **For an enterprise context layer:** everything is in Unity Catalog: comments, tags, properties, constraints, lineage, metric views and the `meta` tables. It can be read through the UC APIs or shared with Delta Sharing, with no separate documentation to keep in sync.

## Verified on a serverless Unity Catalog workspace (10% Synthea sample)

| Item | Result |
|---|---|
| CDM tables and helper tables with comments | 44 (39 CDM + 5 labelled ETL helpers) |
| CDM columns with comments | 440 |
| Primary and foreign keys | 27 + 176 |
| Column tags / table tags in the CDM schema | 311 / 175 (namespaced `omop_*` keys) |
| Bronze column comments with OMOP mapping lineage / PHI-risk tags | 69 / 15 |
| Data dictionary rows | 432 |
| Unmapped source codes in the worklist | 52 (conditions 3, observations 32, medications 9, immunizations 2, procedures 4) |
| Metric views | 3 |
| Genie | "How many patients have type 2 diabetes, including all subtypes, by gender?" produced SQL that expands descendants through `CONCEPT_ANCESTOR` (concept 201826), counts distinct persons and uses the generated joins. "Which source vocabulary has the lowest share of records mapped to a standard concept?" was answered from `source_code_mapping_coverage` (SNOMED, 87.96%) |

Two lessons from testing:

- **Metadata writes on the same table must be sequential.** Comments, column comments and table properties are Delta metadata commits. Running them in parallel on one table lost writes silently (concurrent modification). The notebook now groups statements per table, retries conflicts, and fails the task if any statement still fails, so incomplete context cannot pass unnoticed.
- **Tag keys need to fit the organisation's governed taxonomy.** See #5.

## Verified with the synthetic Japanese claims example

| Item | Result |
|---|---|
| Encoding | CP932 files decoded with `windows-31j`; Japanese headers renamed from the source dictionary |
| Normalisation | Full-width ICD-10 (`Ｅ１１９` to `E11.9`, `Ｉ５０-` to `I50`), half-width katakana (`ﾛｷｿﾌﾟﾛﾌｪﾝ` to `ロキソプロフェン`), Japanese-era dates (`R030418` to 2021-04-18) |
| Coverage | Diagnoses (ICD-10): 93.48% of records; drugs (local codes through `SOURCE_TO_CONCEPT_MAP`): 84.44% |
| Worklist (in Japanese) | ロキソプロフェンNa錠60mg (2,507 records, no ATC code), レバミピド錠100mg (1,881, no ingredient in the vocabulary), 肩こり (1,778, no ICD-10 code on the claim), ツムラ葛根湯エキス顆粒 (667, Kampo) |
| Bronze context | Bilingual column comments that name the Japanese source header and the OMOP target, for example `診療開始日: … Japanese era form (R050412 = 令和5年4月12日). Source column: 診療開始日. Maps to OMOP condition_occurrence.condition_start_date.` |
| Genie, asked in Japanese | 「2型糖尿病の患者は何人いますか？性別ごとに」 answered in Japanese with the concept hierarchy: 男性 227人, 女性 214人 (matches SQL). 「標準コンセプトにマッピングされていない医薬品は？」 listed the three unmapped drugs with counts |
| Curation loop | 「肩こりの患者は何人いますか？」 first returned 0, because Genie searched standard concepts and 肩こり exists only as source text. Adding a source-value rule and one example to the Japanese source profile fixed it: 255 patients, 1,778 records (matches the worklist) |

The last row shows why the context layer is part of the pipeline: a gap found by asking a question was fixed in the source profile, versioned with the code, and applied on the next run, with no change to the data.
