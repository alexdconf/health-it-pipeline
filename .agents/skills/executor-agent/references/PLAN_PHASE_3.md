# Health IT Pipeline — Phase 3: FHIR Ingestion, PySpark OMOP Mapping & Aurora Loading

> **Parent Index**: [PLAN.md](./PLAN.md)

## Objectives

1. Align the repository Python toolchain (`.python-version`, `pyproject.toml`) to **Python 3.11** to match the pinned AWS Glue 5.0 runtime (**Spark 3.5 + Java 17 + Python 3.11**), enabling native `pyright` type-checking and fast local `SparkSession` unit tests inside `./validate_code.sh` and CI.
2. Implement **FHIR R4 ingestion & bulk export** (`src/health_it_pipeline/fhir_io.py`, `scripts/run_fhir_export.sh`) supporting both the local validation stack (**HAPI FHIR R4** -> `$export` -> **LocalStack S3**, plus `--direct-s3` for full-cohort benchmarking) and the AWS target stack (`raw-fhir` S3 -> **AWS HealthLake** `StartFHIRImportJob` -> `StartFHIRExportJob` -> `healthlake-export` S3), producing a single uniform S3 NDJSON contract.
3. Implement **OHDSI Athena vocabulary loading** (`src/health_it_pipeline/vocab.py`, `scripts/load_athena_vocab.sh`) that loads user-downloaded bundles from gitignored `data/athena/` into PostgreSQL `cdm.*` vocabulary tables and S3 Parquet for PySpark joins, paired with a compact checked-in test fixture under `tests/fixtures/athena/` so unit tests, CI, and OMOP FK constraints pass out of the box.
4. Build modular **HIPAA Safe Harbor PySpark ETL** jobs (`src/health_it_pipeline/etl/`) implementing every rule in `docs/ohdsi/fhir_r4_crosswalk.md` and `notes/002-phase-1-remediations.md` — always enforcing Safe Harbor de-identification (dropping direct PHI, 3-digit ZIP truncation, isolating `person_id <-> FHIR Patient.id` in `etl_crosswalk.person_id_map`) and deterministic 32-bit `INTEGER` surrogate keys.
5. Implement **idempotent full-refresh warehouse loading** into PostgreSQL 16 / Amazon Aurora PostgreSQL in strict referential order, followed by OHDSI post-load primary keys, foreign key constraints, indexes, and `cdm.cdm_source` metadata seeding (`sql/omop_cdm_v54/post_load/`).
6. Complete the **Phase 3 Terraform follow-ups** tracked in `notes/004-phase-2-deferred-hipaa-and-infra.md` (`aws_glue_connection`, Glue job arguments, Aurora `master_user_secret_arn` output, and scoped Glue IAM ENI/Secrets Manager permissions) while preserving all workstation fail-closed safeguards.
7. Verify everything with host unit + local `SparkSession` tests (`./validate_code.sh`), Terraform/LocalStack checks (`./validate_infra.sh iac`), and a live end-to-end Docker Compose integration test confirming zero orphan FKs, Safe Harbor compliance, and idempotent re-runs.

---

## Scope Boundaries & Architectural Guardrails

- **In Scope (Phase 3)**:
  - Python 3.11 alignment (`.python-version`, `pyproject.toml`) with runtime dependencies (`boto3`, `httpx`, `psycopg[binary]`) and dev dependency (`pyspark>=3.5,<3.6`).
  - Always-on **HIPAA Safe Harbor de-identification** in the PySpark ETL layer (no opt-out flag):
    - Drop direct structured PHI (`Patient.name`, SSN/MRN identifiers, phone/telecom, street `address_1`).
    - Truncate `location.zip` to 3 digits (`varchar(3)`).
    - Omit raw FHIR `Patient.id` from `cdm.person.person_source_value` (leave `NULL`) and store the `person_id <-> FHIR Patient.id` crosswalk exclusively in `etl_crosswalk.person_id_map`.
  - Dual-environment FHIR ingestion/export (`--mode local` for HAPI FHIR / LocalStack S3; `--mode aws` for S3 `raw-fhir` -> HealthLake `StartFHIRImportJob` -> `StartFHIRExportJob` -> `healthlake-export`, unit-tested via mocks with zero live AWS calls).
  - OHDSI Athena vocabulary loader + documentation for manual `athena.ohdsi.org` downloads into gitignored `data/athena/`, plus a minimal checked-in fixture under `tests/fixtures/athena/`.
  - Modular PySpark FHIR R4 -> OMOP CDM v5.4 ETL + idempotent full-refresh PostgreSQL/Aurora JDBC loader + `post_load/` PK/FK/index/`cdm_source` execution.
  - Phase 3 Terraform updates (`iac/modules/aurora/`, `iac/modules/glue/`, `iac/modules/iam/`, `iac/main.tf`) and removal of the Phase 3-resolved `CKV2_AWS_5` skip on `aws_security_group.glue`.
- **Explicitly Deferred to Phase 4**:
  - AWS Step Functions state machine (ASL JSON), EventBridge triggers, and orchestrated pre-export FHIR / post-load OMOP validation gate states (`iac/modules/orchestration/`).
- **Explicitly Deferred to Phase 5**:
  - Containerized OHDSI R runner, DataQualityDashboard (DQD), and Achilles population characterization.
- **Explicitly Deferred to Phase 6 (HIPAA Compliance & Governance Hardening)**:
  - Customer-Managed KMS Keys (CMKs), AWS Lake Formation fine-grained access control (including locking down `etl_crosswalk.person_id_map`), AWS CloudTrail audit trails, Aurora `rds.force_ssl = 1` / `pgaudit`, and S3 VPC endpoints.
- **Workstation & AWS Cost Guardrails**:
  - Never run `terraform apply` or live AWS HealthLake / Glue / Aurora API calls from a developer workstation; keep `allowed_account_ids = ["000000000000"]` as the default in `iac/variables.tf` and unit-test AWS SDK wrappers strictly with mocks.

---

## Target Repository Layout (Phase 3)

```text
health-it-pipeline/
├── .python-version                                    # Updated to 3.11 (matches AWS Glue 5.0)
├── pyproject.toml                                     # Python 3.11, boto3/httpx/psycopg, dev pyspark 3.5
├── docker-compose.yaml                                # Mounts ./sql and ./tests (ro) into glue; PG JDBC driver config
├── README.md                                          # Updated with Phase 3 local run & Athena download instructions
├── docs/
│   └── ohdsi/
│       └── athena_vocabularies.md                     # Step-by-step OHDSI Athena download & placement guide
├── sql/
│   └── omop_cdm_v54/
│       ├── 01_create_schemas.sql                      # Added `etl_crosswalk` schema + `person_id_map` table
│       └── post_load/
│           └── drop_constraints_for_refresh.sql       # Idempotent pre-refresh FK/PK teardown helper
├── scripts/
│   ├── load_athena_vocab.sh                           # Loads data/athena/ (or --use-fixtures) -> PG + S3 Parquet
│   ├── run_fhir_export.sh                             # Runs HAPI FHIR ingest + $export -> LocalStack S3 (or --direct-s3)
│   └── run_etl_local.sh                               # Runs Glue 5.0 PySpark ETL -> PostgreSQL 16 + post_load SQL
├── src/
│   └── health_it_pipeline/
│       ├── __init__.py
│       ├── config.py                                  # Typed env/CLI settings for local & AWS execution
│       ├── fhir_io.py                                 # HAPI FHIR REST/$export + LocalStack S3 + AWS HealthLake client
│       ├── vocab.py                                   # OHDSI Athena CSV/TSV -> PostgreSQL COPY + S3 Parquet staging
│       └── etl/
│           ├── __init__.py
│           ├── common.py                              # SparkSession, 32-bit surrogate keys, ref parsers, vocab lookup, Safe Harbor
│           ├── demographics.py                        # Patient/Organization -> location, care_site, person, death, person_id_map
│           ├── providers.py                           # Practitioner + PractitionerRole (NPI join) -> provider
│           ├── visits.py                              # Encounter -> visit_occurrence, visit_detail
│           ├── clinical.py                            # Condition, Medication*, Immunization, Procedure, Observation, AllergyIntolerance
│           ├── payers_and_periods.py                  # ExplanationOfBenefit (contained Coverage) -> payer_plan_period; observation_period
│           ├── loader.py                              # Referential-order JDBC loader, Secrets Manager helper, post_load SQL runner
│           └── fhir_to_omop.py                        # AWS Glue 5.0 / spark-submit entrypoint
├── iac/
│   ├── main.tf                                        # Passes private_subnet_ids, glue_sg, Aurora endpoint/secret to glue & iam
│   └── modules/
│       ├── aurora/outputs.tf                          # Exports master_user_secret_arn
│       ├── glue/                                      # Adds aws_glue_connection (VPC/JDBC) + job default_arguments
│       ├── iam/                                       # Adds scoped EC2 ENI + secretsmanager:GetSecretValue permissions
│       └── networking/main.tf                         # Removes resolved Phase 3 CKV2_AWS_5 skip on aws_security_group.glue
├── tests/
│   ├── fixtures/
│   │   ├── athena/                                    # Compact (~50-100 row) checked-in OHDSI vocabulary fixture
│   │   └── fhir/                                      # Tiny checked-in FHIR R4 NDJSON fixtures covering all Synthea edge cases
│   ├── test_fhir_io.py                                # Unit tests for HAPI FHIR / LocalStack S3 & mocked AWS HealthLake
│   ├── test_vocab_loader.py                           # Unit tests for Athena parsing, concept_id=0 & FK coverage
│   ├── test_etl_pyspark.py                            # Fast local SparkSession unit tests for all OMOP mappers & Safe Harbor
│   └── test_phase3_e2e.py                             # @pytest.mark.infra live Compose end-to-end + idempotency test
└── notes/
    ├── 004-phase-2-deferred-hipaa-and-infra.md        # Updated to mark Phase 3 IaC follow-ups completed
    └── 005-phase-3-etl-decisions.md                   # Phase 3 Safe Harbor, Python 3.11, and Athena design record
```

---

## Step 3.0: Runtime Alignment, Dependencies & Crosswalk Schema

Align the Python environment with AWS Glue 5.0 and prepare the isolated Safe Harbor crosswalk schema before writing pipeline code.

**Tasks:**
- [x] Update `.python-version` from `3.14` to `3.11`.
- [x] Update `pyproject.toml`:
  - Set `requires-python = ">=3.11,<3.12"`, `[tool.ruff] target-version = "py311"`, and `[tool.pyright] pythonVersion = "3.11"`.
  - Add minimal runtime dependencies: `boto3>=1.35.0`, `httpx>=0.28.0`, `psycopg[binary]>=3.2.0`.
  - Add dev dependencies: `pyspark>=3.5.0,<3.6.0` (matching Glue 5.0's Spark 3.5 runtime) and `boto3-stubs[s3,healthlake,secretsmanager]` (or equivalent typing support so `pyright` passes cleanly with zero `# type: ignore` sprawl).
  - Run `uv lock` and `uv sync`, then verify `./setup.sh` and `./validate_code.sh` (including `pip-audit` with 0 vulnerabilities).
- [x] Update `sql/omop_cdm_v54/01_create_schemas.sql` to create the isolated Safe Harbor crosswalk schema and table idempotently:
  - `CREATE SCHEMA IF NOT EXISTS etl_crosswalk;`
  - `CREATE TABLE IF NOT EXISTS etl_crosswalk.person_id_map (person_id integer PRIMARY KEY, fhir_patient_id varchar(64) NOT NULL UNIQUE, loaded_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP);`
- [x] Create `sql/omop_cdm_v54/post_load/drop_constraints_for_refresh.sql` (idempotent `DROP CONSTRAINT IF EXISTS` / `TRUNCATE` helper) so full-refresh re-runs succeed cleanly even after `omop_cdm_v54_primary_keys.sql` and `omop_cdm_v54_constraints.sql` have been applied.
- [x] Update `docker-compose.yaml` (`glue` service):
  - Mount `./sql:/home/hadoop/workspace/sql:ro` and `./tests:/home/hadoop/workspace/tests:ro` alongside existing `./src` and `./data` mounts.
  - Ensure PostgreSQL JDBC driver jar is available inside the Glue 5.0 container (verify whether `aws-glue-libs:5` already bundles `postgresql-*.jar` under `/opt/amazon/spark/jars` or configure `spark.jars.packages` / local jar mount).

---

## Step 3.1: FHIR R4 Ingestion & Bulk Export (`src/health_it_pipeline/fhir_io.py`, `scripts/run_fhir_export.sh`)

Establish the uniform S3 NDJSON export contract across both local HAPI FHIR and AWS HealthLake.

> **Why Bounded Local HAPI FHIR Ingestion + `--direct-s3`**: The full 1,132-patient Synthea cohort is ~2.9 GB (>1.2M FHIR resources), which would overwhelm HAPI FHIR's embedded local database if POSTed resource-by-resource. Because PySpark ETL reads solely from S3 NDJSON, ingesting a deterministic **25-patient subset** (matching `ci.yml`'s `./scripts/generate_synthea.sh 25`) through HAPI FHIR -> `$export` -> LocalStack S3 proves the full FHIR server round-trip quickly, while `--direct-s3` syncs the full cohort into the exact same S3 prefix for local full-scale benchmarking.

**Tasks:**
- [x] Create `src/health_it_pipeline/config.py` with typed dataclasses/environment loaders for local (`LOCALSTACK_ENDPOINT`, `HAPI_FHIR_BASE_URL`, `POSTGRES_*`, S3 bucket names) and AWS (`AWS_REGION`, `HEALTHLAKE_DATASTORE_ID`, `HEALTHLAKE_ROLE_ARN`, `DB_SECRET_ARN`) configurations — zero hardcoded credentials.
- [x] Implement `src/health_it_pipeline/fhir_io.py` with CLI/module entrypoints supporting `--mode local` and `--mode aws`:
  - **Local Mode (`--mode local`, default `--max-patients 25`)**:
    - Select a deterministic subset of `max_patients` from `data/synthea/fhir/Patient.ndjson` (sorted by `id`) and filter linked clinical/reference resources (`Organization*.ndjson`, `Location*.ndjson`, `Practitioner*.ndjson`, `PractitionerRole*.ndjson`, `Encounter.ndjson`, `Condition.ndjson`, `Observation.ndjson`, `Medication.ndjson`, `MedicationRequest.ndjson`, `MedicationAdministration.ndjson`, `Procedure.ndjson`, `Immunization.ndjson`, `AllergyIntolerance.ndjson`, `ExplanationOfBenefit.ndjson`).
    - Ingest resources into HAPI FHIR (`POST /fhir`) using chunked FHIR `transaction` Bundles (`PUT <ResourceType>/<id>` for idempotent upserts) in dependency order (infrastructure -> `Patient` -> `Encounter` -> `Medication` -> clinical/EOB resources).
    - Trigger FHIR Bulk Data Export (`GET /fhir/$export?_type=...` with `Accept: application/fhir+json` and `Prefer: respond-async`), poll the `Content-Location` status URL with timeout/backoff until HTTP 200, download each output NDJSON file, and upload to LocalStack S3 under `s3://<healthlake-export-bucket>/export/<run_id>/<ResourceType>.ndjson`.
    - Support `--direct-s3`: upload `data/synthea/fhir/*.ndjson` directly to `s3://<healthlake-export-bucket>/export/<run_id>/` (creating the bucket idempotently in LocalStack if absent) under the exact same S3 prefix contract.
  - **AWS Mode (`--mode aws`)**:
    - Upload local/staged FHIR R4 NDJSON files to `s3://<raw-fhir-bucket>/import/<run_id>/`.
    - Invoke `boto3.client("healthlake").start_fhir_import_job(...)` using the `healthlake-data-access` IAM role and poll `describe_fhir_import_job` until `COMPLETED` (failing fast on `FAILED`/`COMPLETED_WITH_ERRORS`).
    - Invoke `start_fhir_export_job(...)` targeting `s3://<healthlake-export-bucket>/export/<run_id>/` and poll `describe_fhir_export_job` until `COMPLETED`.
- [x] Create `scripts/run_fhir_export.sh` wrapping `uv run python -m health_it_pipeline.fhir_io` with sensible local defaults and pass-through flags (`--max-patients`, `--direct-s3`, `--run-id`).

---

## Step 3.2: OHDSI Athena Vocabulary Strategy, Documentation & Loader (`docs/ohdsi/athena_vocabularies.md`, `tests/fixtures/athena/`, `src/health_it_pipeline/vocab.py`, `scripts/load_athena_vocab.sh`)

Keep multi-GB licensed Athena bundles out of Git while providing a frictionless download guide and a self-contained test fixture.

**Tasks:**
- [x] Create `docs/ohdsi/athena_vocabularies.md` (and link it from `README.md`) with exact, step-by-step instructions for downloading and placing OHDSI Athena vocabularies:
  1. Register/sign in for a free account at `https://athena.ohdsi.org/`.
  2. Navigate to **Download** -> select the required open vocabularies observed in `docs/ohdsi/profiling_notes.md`:
     - Default OMOP core vocabularies (kept checked by default: `Domain`, `Vocabulary`, `Concept Class`, `Relationship`, `OMOP Extension`, `Type Concept`, `Gender`, `Race`, `Ethnicity`, `Visit`, `UCUM`).
     - Additional clinical vocabularies: **`SNOMED`**, **`LOINC`**, **`RxNorm`**, **`CVX`**, **`ICD10CM`** (and **`ICD10`**), **`NUCC`**. *(Note: `CDT` and `CPT4` require separate ADA/UMLS license approvals on Athena; `CDT` dental codes gracefully fall back to `concept_id = 0` with `procedure_source_value` preserved if omitted.)*
  3. Click **Download Vocabularies**, wait for the email notification, and download the `.zip` bundle.
  4. Extract the `.zip` directly into the gitignored **`data/athena/`** directory at the repository root so files sit at:
     - `data/athena/CONCEPT.csv`
     - `data/athena/CONCEPT_RELATIONSHIP.csv`
     - `data/athena/CONCEPT_ANCESTOR.csv`
     - `data/athena/VOCABULARY.csv`
     - `data/athena/DOMAIN.csv`
     - `data/athena/CONCEPT_CLASS.csv`
     - `data/athena/RELATIONSHIP.csv`
     - `data/athena/CONCEPT_SYNONYM.csv`
     - `data/athena/DRUG_STRENGTH.csv`
  5. Run `./scripts/load_athena_vocab.sh` to load PostgreSQL `cdm.*` vocabulary tables and stage Parquet lookup tables to S3.
- [x] Create compact (~50–100 row) checked-in fixture files under `tests/fixtures/athena/` (`CONCEPT.csv`, `CONCEPT_RELATIONSHIP.csv`, `VOCABULARY.csv`, `DOMAIN.csv`, `CONCEPT_CLASS.csv`, `RELATIONSHIP.csv`, tab-delimited matching Athena's exact format):
  - **Must include `concept_id = 0`** (`No matching concept`) plus every hardcoded OMOP standard concept used by the ETL so `omop_cdm_v54_constraints.sql` FKs pass cleanly: `8507` (Male), `8532` (Female), `8527` (White), `8516` (Black), `8515` (Asian), `8657` (AI/AN), `8557` (NHPI), `38003563` (Hispanic/Latino), `38003564` (Not Hispanic/Latino), `9201` (Inpatient), `9202` (Outpatient), `9203` (ER), `5083` (Telehealth), `581476` (Home Visit), `42898160` (Long Term Care), `32817` (EHR), `32838` (EHR prescription), `32818` (EHR administration), `756265` (OMOP CDM v5.4).
  - Include representative source-to-standard `"Maps to"` rows across `SNOMED`, `ICD10CM`/`ICD10`, `LOINC` (both `Measurement` and `Observation` domains to test domain routing), `RxNorm`, `CVX`, `CDT`, `UCUM`, and `NUCC`, plus intentionally unmapped codes to test `concept_id = 0` fallback.
- [x] Implement `src/health_it_pipeline/vocab.py`:
  - Auto-detects `data/athena/` (default) or accepts `--vocab-dir` / `--use-fixtures` (`tests/fixtures/athena/`).
  - Loads Athena tab-delimited CSVs into PostgreSQL `cdm` vocabulary tables (`domain`, `vocabulary`, `concept_class`, `relationship`, `concept`, `concept_relationship`, `concept_synonym`, `concept_ancestor`, `drug_strength`) idempotently using PostgreSQL `COPY ... FROM STDIN WITH (FORMAT csv, DELIMITER E'\t', QUOTE E'\b', HEADER true)` (handling unescaped quotes in Athena descriptions safely).
  - Extracts `vocabulary_version` from `VOCABULARY.csv` (`vocabulary_id = 'None'`) for `cdm.cdm_source`.
  - Stages compact Parquet lookup tables (`concept`, `concept_relationship` filtered to `relationship_id = 'Maps to'` & `invalid_reason IS NULL`) to S3 (`s3://<glue-assets-bucket>/vocab/`) so PySpark jobs perform fast joins without re-parsing multi-GB TSVs.
- [x] Create `scripts/load_athena_vocab.sh` wrapping `uv run python -m health_it_pipeline.vocab`.

---

## Step 3.3: Safe Harbor PySpark FHIR R4 -> OMOP CDM v5.4 ETL (`src/health_it_pipeline/etl/`)

Implement modular, testable PySpark transformations strictly following `docs/ohdsi/fhir_r4_crosswalk.md` and `notes/002-phase-1-remediations.md`.

**Tasks:**
- [x] `src/health_it_pipeline/etl/common.py`:
  - **SparkSession factory**: Configures S3A (`fs.s3a.endpoint`, `path.style.access=true`, `SimpleAWSCredentialsProvider`) when `S3_ENDPOINT_URL` is set (LocalStack) and standard IAM credentials in AWS Glue.
  - **Deterministic 32-bit `INTEGER` surrogate keys**: `assign_surrogate_key(df, key_cols, id_col)` using `F.row_number().over(Window.orderBy(*key_cols)).cast("int")` (guaranteed collision-free and strictly within PostgreSQL `integer` 32-bit signed range `1..2,147,483,647`).
  - **FHIR glob reader**: `read_fhir_ndjson(spark, input_prefix, resource_type)` matching `<ResourceType>*.ndjson` (handling Synthea's timestamped `Organization.*.ndjson`, `Practitioner.*.ndjson`, `PractitionerRole.*.ndjson`, `Location.*.ndjson` and graceful empty DataFrame when an optional resource file is absent).
  - **Reference parsers**: Extract IDs from both direct (`Patient/<uuid>`, `Encounter/<uuid>`, `Medication/<uuid>`) and conditional identifier references (`Practitioner?identifier=http://hl7.org/fhir/sid/us-npi|<npi>`, `Organization?identifier=https://github.com/synthetichealth/synthea|<uuid>`).
  - **Vocabulary mapper**: Map FHIR `coding[].system` URI -> OMOP `vocabulary_id` (`SNOMED`, `LOINC`, `RxNorm`, `CVX`, `ICD10`/`ICD10CM`, `CDT`, `UCUM`, `NUCC`), resolve `source_concept_id` -> standard `concept_id` (`standard_concept = 'S'`) + `domain_id` via `concept_relationship` (`relationship_id = 'Maps to'`, `invalid_reason IS NULL`), falling back to `0` while preserving `*_source_value`.
  - **Safe Harbor & Column Guards**:
    - `truncate_zip_safe_harbor(col)`: Keep only the first 3 digits of US ZIP (`NULL` if malformed).
    - `truncate_varchar(col, max_len)`: Truncate `*_source_value` strings to OMOP DDL max lengths (`50` chars, `20` for `stop_reason`, `10` for `measurement_time`, `9` for `zip`, `2` for `state`).
- [x] `src/health_it_pipeline/etl/demographics.py`:
  - `location`: Deduplicated from `Patient.address[0]` and `Organization.address[0]` — **Safe Harbor enforced**: `address_1 = NULL`, `address_2 = NULL`, `zip = truncate_zip_safe_harbor(postalCode)`, `city`, `state` (2-char), `county = district` (`NULL` in Synthea FHIR), `latitude`/`longitude` omitted (`NULL`) under Safe Harbor.
  - `care_site`: From `Organization*.ndjson` (`care_site_id`, `care_site_name`, `location_id`, `care_site_source_value`).
  - `person` + `etl_crosswalk.person_id_map`: From `Patient.ndjson` — map `gender`, `birthDate` (`year`/`month`/`day`/`birth_datetime`), US Core OMB `race` & `ethnicity` extensions, `location_id`. **Safe Harbor enforced**: drop `Patient.name`, SSN/MRN, phone/telecom; set `person.person_source_value = NULL`; emit `(person_id, fhir_patient_id)` exclusively to `person_id_map`.
  - `death`: From `Patient.ndjson` where `deceasedDateTime IS NOT NULL` (`person_id`, `death_date`, `death_datetime`, `death_type_concept_id = 32817`).
- [x] `src/health_it_pipeline/etl/providers.py`:
  - `provider`: Join `Practitioner*.ndjson` with `PractitionerRole*.ndjson` on 10-digit NPI (`http://hl7.org/fhir/sid/us-npi`) to populate `provider_id`, `provider_name`, `npi`, `gender_concept_id`, `specialty_concept_id` (NUCC via Athena lookup), `specialty_source_value`, and `care_site_id` (via Organization identifier reference).
- [x] `src/health_it_pipeline/etl/visits.py`:
  - `visit_occurrence` & `visit_detail` (1:1 mirror): From `Encounter.ndjson` — resolve `person_id`, `provider_id` (NPI identifier ref), `care_site_id` (Organization identifier ref), map `class.code` (`AMB`->`9202`, `IMP`->`9201`, `EMER`->`9203`, `VR`->`5083`, `HH`->`581476`, `SNF`/`HOSPICE`->`42898160`, else `0`), `period.start`/`period.end` (fallback `period.start`), `visit_type_concept_id = 32817`.
- [x] `src/health_it_pipeline/etl/clinical.py`:
  - `condition_occurrence`: From `Condition.ndjson` (`onsetDateTime` fallback `recordedDate`, nullable `abatementDateTime`, `condition_type_concept_id = 32817`, SNOMED/ICD-10 -> standard concept).
  - `drug_exposure`: Union of:
    - `MedicationRequest.ndjson` (resolving inline `medicationCodeableConcept` **AND** `medicationReference` -> `Medication.ndjson` `$.code.coding[0]` so 27.9% of prescriptions are preserved; `drug_type_concept_id = 32838`; `refills = NULL`; `drug_exposure_end_date` fallback to `authoredOn` since `dispenseRequest` is absent in Synthea v4.0.0).
    - `MedicationAdministration.ndjson` (`effectiveDateTime`, `drug_type_concept_id = 32818`).
    - `Immunization.ndjson` (`patient.reference`, `vaccineCode` CVX, `occurrenceDateTime`, `drug_type_concept_id = 32818`).
  - `procedure_occurrence`: From `Procedure.ndjson` (`performedPeriod.start` fallback `performedDateTime`, `performedPeriod.end`, SNOMED/CDT -> standard concept, `procedure_type_concept_id = 32817`).
  - `measurement` & `observation`:
    - From `Observation.ndjson`: Explode `component[]` when present and non-empty (preserving deterministic `(id, component_idx)` keys), retain single-value `valueQuantity` / `valueCodeableConcept` / `valueString` observations, map UCUM units (`http://unitsofmeasure.org`), and route rows with standard concept `domain_id = 'Measurement'` (or numeric `valueQuantity` when unmapped) to `measurement` and remaining rows to `observation`.
    - Union `AllergyIntolerance.ndjson` (`patient.reference`, `recordedDate` fallback `onsetDateTime`, nullable `visit_occurrence_id`, `observation_type_concept_id = 32817`) into `observation`.
- [x] `src/health_it_pipeline/etl/payers_and_periods.py`:
  - `payer_plan_period`: Extract embedded `contained[?(@.resourceType=='Coverage')]` (fallback `insurance[0].coverage.display`) and `billablePeriod` from `ExplanationOfBenefit.ndjson`, aggregating min/max spans per `(person_id, payer_source_value)`.
  - `observation_period`: Derive one row per `person_id` from `MIN(event_start_date)` (clamped `>= birth_date`) and `MAX(COALESCE(event_end_date, event_start_date))` (clamped `<= death_date` when deceased; fallback to `birth_date` if a patient has zero clinical events) across all clinical event tables, with `period_type_concept_id = 32817`.
- [x] `src/health_it_pipeline/etl/fhir_to_omop.py`:
  - Unified entrypoint accepting CLI arguments (`--s3-input-path`, `--s3-vocab-path`, `--jdbc-url`, `--db-user`, `--db-password`, `--db-secret-arn`, `--skip-post-load`) compatible with both `spark-submit` in Docker Glue 5.0 and AWS Glue 5.0 jobs.

---

## Step 3.4: Idempotent Target Warehouse Loading & Post-Load Lifecycle (`src/health_it_pipeline/etl/loader.py`, `scripts/run_etl_local.sh`)

Load OMOP CDM v5.4 tables cleanly, idempotently, and in strict referential order.

**Tasks:**
- [x] Implement `src/health_it_pipeline/etl/loader.py`:
  - Resolve DB credentials from either environment/CLI args (local PostgreSQL 16) or AWS Secrets Manager (`--db-secret-arn` for Amazon Aurora PostgreSQL).
  - **Idempotent Full-Refresh Pre-Load**: Execute `drop_constraints_for_refresh.sql` and truncate clinical + crosswalk tables in reverse FK order (leaving `cdm` vocabulary tables intact).
  - **Referential-Order JDBC Load**: Write DataFrames with `mode("append")` and explicit JDBC column alignment/types in strict order:
    1. `cdm.location` -> `cdm.care_site` -> `cdm.provider`
    2. `cdm.person` -> `etl_crosswalk.person_id_map` -> `cdm.death` -> `cdm.observation_period`
    3. `cdm.visit_occurrence` -> `cdm.visit_detail`
    4. `cdm.condition_occurrence`, `cdm.drug_exposure`, `cdm.procedure_occurrence`, `cdm.measurement`, `cdm.observation`, `cdm.payer_plan_period`
  - **Post-Load OHDSI Lifecycle**: Apply `sql/omop_cdm_v54/post_load/omop_cdm_v54_primary_keys.sql`, `omop_cdm_v54_constraints.sql`, `omop_cdm_v54_indices.sql`, and `seed_cdm_source.sql` (injecting the actual loaded `vocabulary_version` and release dates).
- [x] Create `scripts/run_etl_local.sh` executing `docker compose exec -T glue spark-submit ... /home/hadoop/workspace/src/health_it_pipeline/etl/fhir_to_omop.py` wired to LocalStack S3 and local PostgreSQL 16, followed by post-load SQL application and summary row-count output.

---

## Step 3.5: Phase 3 Terraform Updates (`iac/`)

Complete the exact Phase 3 IaC follow-ups documented in `notes/004-phase-2-deferred-hipaa-and-infra.md`.

**Tasks:**
- [x] `iac/modules/aurora/outputs.tf`: Export `master_user_secret_arn` (`aws_rds_cluster.omop.master_user_secret[0].secret_arn`) and `database_name`.
- [x] `iac/modules/glue/`:
  - Add `aws_glue_connection.aurora_omop` (`connection_type = "JDBC"` or `"NETWORK"`) referencing `module.networking[0].private_subnet_ids[0]`, its AZ, and `module.networking[0].glue_security_group_id`.
  - Wire `connections = [aws_glue_connection.aurora_omop.name]` and pipeline `default_arguments` (`--s3-input-path`, `--s3-vocab-path`, `--jdbc-url`, `--db-secret-arn`, `--extra-py-files`) on `aws_glue_job.fhir_to_omop`.
- [x] `iac/modules/networking/main.tf`: Remove the Phase 3-resolved `CKV2_AWS_5` skip on `aws_security_group.glue` once attached to `aws_glue_connection` (verify via `checkov` whether Checkov's graph traces cross-module `count` attachment; document any remaining graph limitation in `notes/004`).
- [x] `iac/modules/iam/`:
  - Add least-privilege VPC/ENI permissions required by Glue VPC connections (`ec2:DescribeVpcEndpoints`, `ec2:DescribeRouteTables`, `ec2:CreateNetworkInterface`, `ec2:DeleteNetworkInterface`, `ec2:DescribeNetworkInterfaces`, `ec2:DescribeSecurityGroups`, `ec2:DescribeSubnets`, `ec2:DescribeVpcAttribute`, `ec2:CreateTags`/`ec2:DeleteTags` conditioned on `aws:TagKeys` = `aws-glue-service-resource`).
  - Add conditional `secretsmanager:GetSecretValue` statement scoped strictly to `var.aurora_master_secret_arn` (only when non-empty / AWS-only resources enabled, so LocalStack `enable_aws_only_resources = false` tests continue passing cleanly).
- [x] Update `notes/004-phase-2-deferred-hipaa-and-infra.md` marking Phase 3 IaC items completed, and create `notes/005-phase-3-etl-decisions.md` documenting Safe Harbor implementation, Python 3.11 alignment, 32-bit surrogate keys, and Athena vocabulary handling.

---

## Step 3.6: Automated Testing & End-to-End Verification (`tests/`)

Verify both fast offline/unit correctness and full containerized pipeline execution.

**Tasks:**
- [x] Create tiny, self-contained FHIR R4 NDJSON fixtures under `tests/fixtures/fhir/` covering:
  - `Patient` (with name, address, 5-digit ZIP, SSN identifier, geolocation, race/ethnicity, 1 alive + 1 deceased).
  - `Organization`, `Practitioner`, `PractitionerRole` (NPI & conditional identifier references).
  - `Encounter` (ambulatory, inpatient, emergency).
  - `Condition` (SNOMED + ICD-10-CM + unmapped code).
  - `Observation` (multi-component Blood Pressure panel + numeric lab + categorical survey + missing encounter).
  - `MedicationRequest` (both inline `medicationCodeableConcept` and `medicationReference` -> `Medication.ndjson`, absent `dispenseRequest`), `MedicationAdministration`, `Immunization` (CVX).
  - `Procedure` (SNOMED + CDT), `AllergyIntolerance`, `ExplanationOfBenefit` (with `contained` `Coverage`).
- [x] Add host unit & local `SparkSession` tests (executed automatically by `./validate_code.sh` and `ci.yml`):
  - `tests/test_fhir_io.py`: Bounded cohort filtering, dependency-ordered transaction bundle generation, mocked HAPI FHIR `$export` polling + S3 upload, and mocked AWS HealthLake `StartFHIRImportJob`/`StartFHIRExportJob` flows.
  - `tests/test_vocab_loader.py`: Fixture Athena TSV integrity (including `concept_id = 0` and all hardcoded OMOP concepts), `vocabulary_version` extraction, and Parquet staging.
  - `tests/test_etl_pyspark.py`: Local `SparkSession` tests over `tests/fixtures/fhir/` + `tests/fixtures/athena/` asserting:
    - Safe Harbor enforcement (`person.person_source_value IS NULL`, `location.address_1 IS NULL`, 3-digit `location.zip`, no patient names/SSNs/lat-lon in `cdm`, `etl_crosswalk.person_id_map` populated).
    - Deterministic 32-bit `INTEGER` surrogate keys (reproducible across runs, positive, `< 2^31`).
    - `MedicationRequest.medicationReference` join resolves RxNorm code from `Medication.ndjson`, `refills IS NULL`, `drug_exposure_end_date == drug_exposure_start_date`.
    - `Observation.component[]` explodes into separate rows and routes `Measurement` vs. `Observation` by standard concept `domain_id`.
    - `"Maps to"` maps non-standard ICD-10-CM to standard SNOMED, and unmapped codes resolve to `concept_id = 0` with `*_source_value` preserved.
    - `observation_period` clamped to `[birth_date, death_date]`.
- [x] Add live local-stack end-to-end test `tests/test_phase3_e2e.py` (marked `@pytest.mark.infra`, executed by `./validate_infra.sh iac` or standalone against running `docker compose` stack):
  - Runs `./scripts/load_athena_vocab.sh --use-fixtures`, `./scripts/run_fhir_export.sh --max-patients 10`, and `./scripts/run_etl_local.sh`.
  - Queries PostgreSQL 16 to assert:
    - Non-zero rows in `cdm.person`, `cdm.location`, `cdm.care_site`, `cdm.provider`, `cdm.observation_period`, `cdm.visit_occurrence`, `cdm.condition_occurrence`, `cdm.drug_exposure`, `cdm.procedure_occurrence`, `cdm.measurement`, `cdm.observation`, `cdm.payer_plan_period`, `cdm.cdm_source`, and `etl_crosswalk.person_id_map`.
    - All OMOP CDM v5.4 PKs and FKs from `post_load/` are active with zero constraint violations and zero orphan FKs.
    - Safe Harbor SQL assertions (`SELECT COUNT(*) FROM cdm.person WHERE person_source_value IS NOT NULL` == `0`; `SELECT COUNT(*) FROM cdm.location WHERE address_1 IS NOT NULL OR LENGTH(zip) > 3` == `0`).
    - **Idempotency**: Re-running `./scripts/run_etl_local.sh` produces identical row counts across all tables with zero duplicates.
- [x] Update `README.md` with Phase 3 local reproduction commands and a link to `docs/ohdsi/athena_vocabularies.md`.

---

## Phase 3 Exit Criteria & Verification Gates

Before transitioning to Phase 4 (Step Functions Orchestration & Non-DQD Validation Gates), verify all items below:

- [x] `.python-version` is `3.11`, `setup.sh` exits `0`, and `bash -n setup.sh validate_code.sh validate_infra.sh scripts/*.sh` passes cleanly.
- [x] `./validate_code.sh` exits `0` (`ruff`, `pyright`, `bandit`, pinned `semgrep==1.187.0`, `pip-audit` [0 vulnerabilities], and `pytest` including local `SparkSession` PySpark ETL unit tests).
- [x] `./validate_infra.sh iac` exits `0` end-to-end:
  - Stage 1 passes (`docker compose config -q`, `terraform fmt -check`, `terraform validate`, `tflint`, `checkov` with 0 unmitigated findings).
  - Stage 2 passes (`lstk tf test` passes `iac/tests/localstack.tftest.hcl`, live container smoke tests pass, and `tests/test_phase3_e2e.py` passes full HAPI FHIR -> LocalStack S3 -> Glue 5.0 PySpark -> PostgreSQL 16 load + post-load PK/FK/index/`cdm_source` + Safe Harbor + idempotency checks).
- [x] `docs/ohdsi/athena_vocabularies.md` clearly documents downloading & placing `athena.ohdsi.org` bundles into gitignored `data/athena/`, and `scripts/load_athena_vocab.sh` works with both `data/athena/` and `--use-fixtures`.
- [x] `notes/004-phase-2-deferred-hipaa-and-infra.md` and `notes/005-phase-3-etl-decisions.md` are up to date, and no large/sensitive files (`data/athena/`, `data/synthea/`, `.env`) are tracked in Git.
