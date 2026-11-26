# OHDSI CDM v5.4 specification (vendored)

These two files are copied unchanged from the OHDSI Common Data Model repository:

| File | Upstream path |
|---|---|
| `OMOP_CDMv5.4_Field_Level.csv` | `inst/csv/OMOP_CDMv5.4_Field_Level.csv` |
| `OMOP_CDMv5.4_Table_Level.csv` | `inst/csv/OMOP_CDMv5.4_Table_Level.csv` |

- Repository: https://github.com/OHDSI/CommonDataModel
- Commit: `b90ae94430e9a266891890a549ac188137fd7f00` (2026-10-28)
- Licence: Apache License 2.0 (as declared in the upstream package `DESCRIPTION`)

The commit is newer than the `v5.4.3` tag (2026-08-04) on purpose. Fixes to the Spark DDL (missing PRIMARY KEY statements and invalid ZORDER clauses) were merged to `main` after that tag. The field and table specifications used here are the same CDM v5.4 model.

`tools/generate_cdm_ddl.py` reads these files to produce `2-omop54-cdm-setup.sql`. To move to a later CDM version, vendor the matching CSVs into a new folder and re-run the generator with `--spec-dir` and `--cdm-version`.
