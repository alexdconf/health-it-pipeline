# 005 — Phase 3 ETL, Safe Harbor & Runtime Design Decisions

*Date: 2026-12-03*  
*Context: Phase 3 (`PLAN_PHASE_3.md`) implements FHIR R4 ingestion & bulk export, OHDSI Athena vocabulary loading, HIPAA Safe Harbor PySpark FHIR R4 -> OMOP CDM v5.4 ETL, idempotent PostgreSQL/Aurora loading, and Phase 3 Glue/IAM/Aurora Terraform wiring.*

---

## 1. Python 3.11 Alignment with AWS Glue 5.0

- **Decision**: Aligned `.python-version` and `pyproject.toml` (`requires-python = ">=3.11,<3.12"`) to **Python 3.11** and added `pyspark>=3.5.0,<3.6.0` as a dev dependency.
- **Rationale**: AWS Glue 5.0 runs **Spark 3.5 + Java 17 + Python 3.11**. Aligning the host environment eliminates runtime/syntax drift between local development, `pyright`, `ruff`, host `SparkSession` unit tests, and the Glue 5.0 container / AWS Glue jobs.

## 2. Always-On HIPAA Safe Harbor De-Identification

- **Decision**: Enforce HIPAA Safe Harbor de-identification unconditionally inside the PySpark ETL layer (`src/health_it_pipeline/etl/demographics.py`) with no opt-out flag:
  - Direct structured PHI (`Patient.name`, SSN/MRN `identifier`, `telecom`, street `address_1`/`address_2`, and geolocation `latitude`/`longitude`) is dropped and never written to `cdm.*`.
  - `cdm.location.zip` is truncated to the first 3 digits (`truncate_zip_safe_harbor`).
  - `cdm.person.person_source_value` is always `NULL`.
  - The re-identification crosswalk `(person_id, fhir_patient_id, loaded_at)` is isolated exclusively in `etl_crosswalk.person_id_map` (ready to be locked down under Lake Formation / RBAC in Phase 6).

## 3. Deterministic 32-Bit `INTEGER` Surrogate Keys

- **Decision**: Generate OMOP surrogate keys via `F.row_number().over(Window.orderBy(*key_cols)).cast("int")` (`assign_surrogate_key` in `common.py`).
- **Rationale**: PostgreSQL OMOP CDM v5.4 DDL defines all primary/foreign keys (`person_id`, `visit_occurrence_id`, `measurement_id`, etc.) as signed 32-bit `INTEGER`. Sorted `row_number()` guarantees collision-free, strictly positive, deterministic 32-bit integers reproducible across idempotent full-refresh runs.

## 4. OHDSI Athena Vocabulary Strategy

- **Decision**: Keep multi-GB licensed Athena bundles out of Git (`data/athena/` gitignored), document manual downloads in `docs/ohdsi/athena_vocabularies.md`, and provide a compact checked-in fixture under `tests/fixtures/athena/` for CI and offline/local validation.
- **Loading & Staging (`src/health_it_pipeline/vocab.py`)**:
  - Uses PostgreSQL `COPY ... FROM STDIN WITH (FORMAT csv, DELIMITER E'\t', QUOTE E'\b', HEADER true)` to safely handle unescaped quotes in Athena descriptions, dropping dependent FKs, vocabulary PKs, and vocabulary secondary indexes before reload.
  - Streams `CONCEPT.csv` and active `"Maps to"` rows from `CONCEPT_RELATIONSHIP.csv` into compact Snappy Parquet files via `pyarrow` and uploads them to `s3://<glue-assets-bucket>/vocab/` so PySpark ETL jobs perform fast broadcast joins without re-parsing multi-GB TSVs.
- **1-to-Many `"Maps to"` Tie-Breaking (`build_vocab_lookup` in `src/health_it_pipeline/etl/common.py`)**:
  - When a source concept has multiple active `"Maps to"` targets (1-to-many fan-out), `build_vocab_lookup()` deterministically selects the single target with the lowest `standard_concept_id` (preferring active source concepts and valid standard targets first) rather than exploding one FHIR resource into multiple OMOP clinical rows. This keeps 1:1 FHIR-to-OMOP row cardinality and deterministic surrogate keys in Phase 3, and is verified by the `FANOUT-001` test fixture.

## 5. Pure-JVM JDBC Loading & Post-Load Lifecycle

- **Decision**: `src/health_it_pipeline/etl/loader.py` executes pre-refresh teardown (`drop_constraints_for_refresh.sql`), referential-order JDBC writes, `cdm.cdm_source` seeding, and OHDSI post-load PK/FK/index scripts using Spark's JVM JDBC driver (`org.postgresql.Driver`).
- **Rationale**: AWS Glue 5.0 ships with `pyspark`, `boto3`, and JDBC drivers, but not `psycopg` or `psql`. Using JVM JDBC directly makes `fhir_to_omop.py` completely self-contained in both AWS Glue 5.0 and the local `aws-glue-libs:5` container.
- **Glue `--extra-files` SQL Staging**: `iac/modules/glue/main.tf` stages all four post-load SQL scripts via `--extra-files` (`--sql-dir = "."`), and `resolve_sql_script_path()` resolves both the nested local repo layout (`sql/omop_cdm_v54/post_load/`) and flat AWS Glue working directory.

## 6. Bounded Local HAPI FHIR Ingestion, HealthLake Export Patterns & `--direct-s3`

- **Decision**: `fhir_io.py` supports `--mode local` (deterministic bounded cohort, default 25 patients, ingested via chunked idempotent `PUT` transaction bundles into HAPI FHIR -> `$export` -> LocalStack S3), `--direct-s3` (uploads full `data/synthea/fhir/*.ndjson` directly to the exact same S3 export prefix for local benchmarking), and `--mode aws` (S3 `raw-fhir` -> AWS HealthLake `StartFHIRImportJob` -> `StartFHIRExportJob` -> `healthlake-export`).
- **S3 / HealthLake Read Compatibility (`common.py`)**: `read_fhir_ndjson()` matches exact, Synthea dotted (`<Type>.*.ndjson`), underscored (`<Type>_*.ndjson`), and AWS HealthLake hyphenated/nested (`<Type>-*.ndjson`, `*/<Type>-*.ndjson`) files while avoiding prefix collisions (`Practitioner` vs. `PractitionerRole`, `Medication` vs. `MedicationRequest`). `normalize_s3_path()` rewrites `s3://` to `s3a://` only when `S3_ENDPOINT_URL` is set (LocalStack), preserving native `s3://` in AWS Glue.

*See [006-phase-3-remediations.md](./006-phase-3-remediations.md) for the full log of Phase 3 critic findings and remediations across all three review passes.*
