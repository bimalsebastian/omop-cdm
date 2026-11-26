# Mapping review app

Streamlit Databricks App for step 2 of the mapping review loop: reviewers work through the unmapped
source codes (`meta_schema.unmapped_source_codes`) and their candidate standard concepts
(`meta_schema.mapping_candidates`, from `30-mapping-candidates`), and record decisions in
`meta_schema.mapping_decisions`.

- **Propose**: pick a candidate, enter another concept id (checked against the vocabulary: it must be a
  valid standard concept), or record that no standard concept fits.
- **Approve**: a *different* reviewer approves or rejects each proposal (separation of duties). The app
  identifies reviewers by the signed-in user (`X-Forwarded-Email`); it reads and writes through the app's
  service principal, so grant it access with `32-grant-app-access`.
- `31-mapping-release` publishes approved decisions as a versioned release.

Deployed by the bundle (`resources.apps.mapping_review` in `databricks.yml`), which sets:

| Variable | Meaning |
|---|---|
| `DATABRICKS_WAREHOUSE_ID` | SQL warehouse (app resource `sql-warehouse`) |
| `OMOP_CATALOG` | catalog of the OMOP schemas |
| `OMOP_SOURCES` | `label|meta_schema|cdm_schema` entries separated by `;`, one per source CDM |
