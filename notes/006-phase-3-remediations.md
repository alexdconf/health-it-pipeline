# 006 — Phase 3 Critic Reviews & Remediations

*Date: 2026-12-03*  
*Context: Post-implementation independent critic reviews of Phase 3 (`phase3` branch) covering OHDSI Athena vocabulary fixtures, PySpark Safe Harbor ETL correctness, AWS Glue 5.0 / HealthLake compatibility, and test signal.*

Three remediation passes (`d4ee2045`, `308b0780`, `341edcaf`) were completed and verified before closing Phase 3.

---

## Pass 1 (`d4ee2045`) — Vocabulary Filtering, Three-Valued Logic Bug & Test Signal

### 1. Active `invalid_reason` Filtering in `build_vocab_lookup`
- **File**: `src/health_it_pipeline/etl/common.py`
- **Finding**: `build_vocab_lookup()` filtered standard targets on `standard_concept == 'S'` without excluding deprecated/invalid concepts (`invalid_reason IS NOT NULL`), and the direct-standard fallback and deduplication window did not guard against or deprioritize invalid source concepts.
- **Remediation**: Filtered target concepts and direct-standard fallbacks on `invalid_reason IS NULL` (or blank), and prioritized active source concepts ahead of deprecated ones in the deterministic deduplication window.

### 2. SQL Three-Valued Logic Bug Dropping Unmapped Non-Numeric Observations
- **File**: `src/health_it_pipeline/etl/clinical.py`
- **Finding**: Adding an unmapped string `Observation` test exposed that `is_measurement` evaluated to `NULL` when `_domain_id IS NULL` and `_val_num IS NULL`, causing both `filter(is_measurement)` and `filter(~is_measurement)` to drop unmapped non-numeric observations.
- **Remediation**: Rewrote `is_measurement` using `eqNullSafe(F.lit("Measurement"))` wrapped in `F.coalesce(..., F.lit(False))` so routing is strictly two-valued (`True`/`False`).

### 3. Adversarial OHDSI Athena & FHIR Fixtures
- **Files**: `tests/fixtures/athena/{CONCEPT,CONCEPT_RELATIONSHIP,RELATIONSHIP}.csv`, `tests/fixtures/fhir/{Condition,Observation}.ndjson`
- **Finding**: Initial fixtures contained only clean `"Maps to"` rows and lacked unescaped quotes, deprecated concepts, Classification concepts, 1-to-many fan-outs, and `ICD10 -> ICD10CM` fallback cases—making filter and parser tests trivially satisfied.
- **Remediation**:
  - Added unescaped double-quotes in `CONCEPT.csv` (`Insulin 100 UNT/ML "Regular" Injectable Solution`), Classification (`'C'`), deprecated standard (`'D'`), deprecated-source-to-active-target, 1-to-many `"Maps to"` fan-out, and an `ICD10CM`-only code (`E11.9`) exercised via `http://hl7.org/fhir/sid/icd-10`.
  - Added non-`"Maps to"` (`Mapped from`, `Is a`) and invalid (`'D'`, `'U'`) decoy rows to `CONCEPT_RELATIONSHIP.csv`.
  - Replaced fabricated custom-range CDT ID `2000000001` with realistic Athena CDT concept ID `2110315`.
  - Added unmapped numeric and unmapped string `Observation` fixtures to test fallback domain routing.

### 4. Expanded Unit, Parquet-Parity, Safe Harbor & E2E Assertions
- **Files**: `tests/test_vocab_loader.py`, `tests/test_etl_pyspark.py`, `tests/test_phase3_e2e.py`
- **Remediation**:
  - Added tests for `resolve_vocab_dir`, `extract_vocabulary_version` edge cases (missing file, missing `None` row, 20-char truncation), multi-batch Parquet flushing (`batch_size=2`), and strict decoy exclusion.
  - Added `test_parquet_vocab_path_matches_tsv_outputs` verifying full 15-table output parity between the Parquet and TSV vocabulary branches.
  - Added `cdm.death`, `cdm.care_site`, demographic/location deduplication, `visit_occurrence.provider_id`, clinical FK, 15-table deterministic 32-bit PK, and all-`cdm.*` string-column PHI token scan assertions.
  - Tightened `tests/test_phase3_e2e.py` to assert `vocabulary_version == "v5.0 2025-01-01"` on `cdm.cdm_source` and `convalidated = true` on `pg_constraint` FKs.

---

## Pass 2 (`308b0780`) — AWS Glue Packaging, HealthLake Export Paths & Defensive Filtering

### 5. AWS Glue `--extra-files` SQL Staging & Path Resolution
- **Files**: `iac/modules/glue/main.tf`, `src/health_it_pipeline/etl/loader.py`
- **Finding**: `aws_glue_job.fhir_to_omop` did not stage post-load SQL scripts via `--extra-files`, and `loader.py` assumed the nested local repo layout (`<sql_dir>/post_load/<file>`), which would fail in AWS Glue where `--extra-files` lands flat in the job working directory.
- **Remediation**: Wired all four post-load SQL scripts into `--extra-files` with `--sql-dir = "."` in `iac/modules/glue/main.tf`, and added `resolve_sql_script_path()` in `loader.py` checking `<sql_dir>/post_load/<file>`, `<sql_dir>/<file>`, and `Path.cwd() / <file>`.

### 6. AWS HealthLake Hyphenated/Nested NDJSON Globbing & Conditional `s3a://` Rewrite
- **File**: `src/health_it_pipeline/etl/common.py`
- **Finding**:
  - AWS HealthLake bulk exports write hyphenated filenames (and job-prefixed subdirectories) such as `<ResourceType>-*.ndjson` and `*/<ResourceType>-*.ndjson`, which `read_fhir_ndjson()` did not match.
  - `normalize_s3_path()` unconditionally rewrote `s3://` to `s3a://` even in native AWS Glue where `s3://` (EMRFS) is preferred when `S3_ENDPOINT_URL` is unset.
- **Remediation**: Extended `read_fhir_ndjson()` to match exact, dotted, underscored, hyphenated, and one-level nested HealthLake patterns (while avoiding prefix collisions), and gated `s3://` -> `s3a://` conversion on `os.environ.get("S3_ENDPOINT_URL")`.

### 7. Defensive Filtering in `build_vocab_lookup` & Edge-Case Unit Tests
- **Files**: `src/health_it_pipeline/etl/common.py`, `tests/test_etl_pyspark.py`, `tests/test_fhir_io.py`, `tests/test_vocab_loader.py`
- **Remediation**:
  - Added defensive `relationship_id == 'Maps to'` and `invalid_reason` filtering directly inside `build_vocab_lookup()` so callers passing unfiltered `concept_relationship` DataFrames remain safe.
  - Added unit tests for HealthLake globbing, `normalize_s3_path`, `resolve_sql_script_path`, `truncate_zip_safe_harbor`, missing optional FHIR files & zero-event `observation_period` fallback, HAPI sanitization/error/timeout paths, and `load_vocab_to_postgres`.

---

## Pass 3 (`341edcaf`) — Vocabulary Index Teardown & DDL Schema-Parity Tests

### 8. Vocabulary Secondary Index Teardown Before Reload
- **File**: `src/health_it_pipeline/vocab.py`
- **Finding**: `_drop_vocab_dependent_constraints()` dropped FKs and vocabulary PKs before `TRUNCATE` + `COPY`, but left secondary indexes created by `omop_cdm_v54_indices.sql` in place on vocabulary tables—slowing reloads and risking index conflicts on re-apply.
- **Remediation**: Extended `_drop_vocab_dependent_constraints()` to drop secondary indexes across all 9 `cdm` vocabulary tables before reload.

### 9. PostgreSQL OMOP DDL Column-Parity & `truncate_varchar` Coverage
- **Files**: `tests/test_etl_pyspark.py`, `tests/test_vocab_loader.py`, `tests/test_phase3_e2e.py`, `notes/005-phase-3-etl-decisions.md`, `README.md`
- **Remediation**:
  - Added `test_output_dataframe_columns_match_postgresql_omop_ddl` verifying every PySpark output DataFrame's column names and order match `sql/omop_cdm_v54/02_omop_cdm_v54_ddl.sql` and `01_create_schemas.sql`, plus `test_truncate_varchar_enforces_max_length_and_preserves_nulls`.
  - Documented 1-to-many `"Maps to"` tie-breaking and vocabulary index teardown in `notes/005-phase-3-etl-decisions.md` and updated `README.md` script listings.
