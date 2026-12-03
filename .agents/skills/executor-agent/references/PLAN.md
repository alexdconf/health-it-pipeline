# Health IT Pipeline — Implementation Plan (Index)

## Project Overview & Target Architecture

Build an end-to-end **HL7 FHIR R4 to OMOP CDM v5.4** clinical data pipeline using AWS managed services in production and a lightweight containerized stack for local validation.

- **AWS Target Stack**: **AWS HealthLake** (FHIR R4 datastore & bulk NDJSON export) -> **Amazon S3** -> **AWS Glue (PySpark)** (FHIR R4 -> OMOP CDM v5.4 ETL + OHDSI Athena vocabularies) -> **Amazon Aurora PostgreSQL** (OMOP CDM v5.4 warehouse).
- **Local Validation Stack**: **LocalStack Community** (S3, IAM, Step Functions) + Docker containers for **HAPI FHIR** (HealthLake stand-in), **AWS Glue PySpark** (`amazon/aws-glue-libs`), and **PostgreSQL 16** (Aurora stand-in).

```mermaid
flowchart LR
    subgraph Phase1["Phase 1: Synthetic Data & OHDSI Assessment"]
        SYN["Synthea (Java 17)<br/>Dual Export"]
        NDJSON["FHIR R4 Bulk NDJSON<br/>data/synthea/fhir/"]
        CSV["Synthea Native CSVs<br/>data/synthea/csv/"]
        WR["OHDSI WhiteRabbit<br/>(CLI Scan)"]
        SR["ScanReport.xlsx"]
        RIAH["Rabbit-in-a-Hat<br/>(OMOP CDM v5.4)"]
        SPEC["ETL Spec +<br/>FHIR R4 Crosswalk"]

        SYN --> NDJSON
        SYN --> CSV
        CSV --> WR --> SR --> RIAH --> SPEC
    end

    subgraph Phase2["Phase 2: Infrastructure & Local Validation (Terraform + Docker Compose)"]
        HL["AWS HealthLake<br/>(Local: HAPI FHIR)"]
        S3["Amazon S3 & IAM<br/>(Local: LocalStack Community)"]
        GLUE["AWS Glue PySpark<br/>(Local: Glue Container)"]
        AURORA["Amazon Aurora PostgreSQL<br/>OMOP CDM v5.4<br/>(Local: PostgreSQL 16)"]
    end

    NDJSON -->|"Phase 3: Ingest & Export"| HL --> S3 -->|"Phase 3: PySpark ETL"| GLUE -->|"Phase 3: Load"| AURORA
    SPEC -.-> GLUE
```

---

## Shared Conventions

- **Java Runtime**: Eclipse Temurin **Java 17 LTS** (via SDKMAN) for Synthea, OHDSI WhiteRabbit/Rabbit-in-a-Hat, and PySpark/Glue compatibility.
- **Python Runtime**: Managed via `uv` (`pyproject.toml` / `.python-version`).
- **Scripting Convention**: Prefer **Bash scripts** (`setup.sh`, `scripts/*.sh`) for invoking and orchestrating Java-based tools; use **Python (`uv` + `pytest`)** for data validation, tests, and ETL logic.
- **Git Hygiene**: Ignore large/reproducible artifacts (`data/synthea/`, `tools/`) while versioning configuration, scripts, IaC, and OHDSI design deliverables (`config/`, `scripts/`, `docs/ohdsi/`).

---

## Plan Phases

| Phase | Document | Scope | Status |
| :--- | :--- | :--- | :--- |
| **Phase 1** | [PLAN_PHASE_1.md](./PLAN_PHASE_1.md) | Environment preflight (`setup.sh`), Synthea dual export (FHIR R4 Bulk NDJSON + CSV), OHDSI WhiteRabbit profiling, and Rabbit-in-a-Hat OMOP CDM v5.4 mapping + FHIR R4 crosswalk | **Completed** |
| **Phase 2** | [PLAN_PHASE_2.md](./PLAN_PHASE_2.md) | AWS Terraform IaC (`iac/`), LocalStack Community + `docker-compose.yaml` local validation stack (HAPI FHIR, Glue 5.0 PySpark, PostgreSQL 16 with OMOP CDM v5.4 DDL), and infrastructure validation gates (`validate_infra.sh`) | **Completed** |
| **Phase 3** | [PLAN_PHASE_3.md](./PLAN_PHASE_3.md) | HealthLake / HAPI FHIR ingestion & S3 export, Safe Harbor PySpark FHIR R4 -> OMOP CDM v5.4 transformation (with Athena vocabularies), Aurora / PostgreSQL 16 loading, and Phase 3 Glue/IAM Terraform updates | **Ready for Execution** |
| **Phase 4** | *(Upcoming — `PLAN_PHASE_4.md`)* | AWS Step Functions + EventBridge orchestration (`iac/` updates) with pre-export FHIR and post-load OMOP validation gates tested locally in LocalStack | **Outlined Below** |
| **Phase 5** | *(Upcoming — `PLAN_PHASE_5.md`)* | OHDSI DataQualityDashboard (DQD) conformance/plausibility checks and Achilles population characterization | **Outlined Below** |
| **Phase 6** | *(Upcoming — `PLAN_PHASE_6.md`)* | HIPAA compliance & governance hardening in Terraform (`iac/`): AWS KMS, AWS Lake Formation, and AWS CloudTrail | **Outlined Below** |

---

## Phase 2 Outline: Infrastructure & Local Validation Stack

> *See detailed tasks and exit criteria in [PLAN_PHASE_2.md](./PLAN_PHASE_2.md).*

1. **AWS Infrastructure as Code (`iac/`) with Terraform**
   - Single root module (`iac/main.tf` + `iac/modules/*`) with `var.enable_aws_only_resources` (`default = true` for AWS/static analysis; set to `false` inside `iac/tests/localstack.tftest.hcl` for LocalStack tests):
     - **Storage & Security**: S3 buckets (raw FHIR NDJSON landing, HealthLake export, Glue scripts/staging), baseline encryption/public-access blocks, and least-privilege IAM roles/policies (HIPAA CMK KMS, Lake Formation, CloudTrail deferred to Phase 6).
     - **Clinical Store**: AWS HealthLake FHIR R4 datastore via `aws_cloudformation_stack` (using the existing `hashicorp/aws` provider).
     - **Transform**: AWS Glue Data Catalog and PySpark ETL job stub (Step Functions & EventBridge Terraform module deferred to Phase 4).
     - **Target Warehouse**: Amazon Aurora PostgreSQL 16 cluster configured for OMOP CDM v5.4.

2. **Local Pipeline & Validation Stack (`docker-compose.yaml`)**
   - Define a single `docker-compose.yaml` at the repository root (plus `.dockerignore` and `.env.example`) with **pinned image tags** (no `:latest`):
     - **LocalStack Community**: Emulates S3, IAM, and Step Functions (`SERVICES=s3,iam,stepfunctions,sts`) for Terraform integration tests and local pipeline runs.
     - **HAPI FHIR (FHIR R4)**: Local stand-in for AWS HealthLake to ingest and serve Synthea FHIR R4 data.
     - **AWS Glue 5.0 PySpark Container** (`public.ecr.aws/glue/aws-glue-libs:glue_libs_5.0.0_image_01`, `platform: linux/amd64`): Local Spark 3.5 / Java 17 runtime wired to LocalStack S3 and local PostgreSQL.
     - **PostgreSQL 16**: Local stand-in for Amazon Aurora PostgreSQL, bootstrapped with pinned OMOP CDM v5.4 table DDL (with PKs/FKs/indexes and `cdm_source` seeding separated into post-load scripts for Phase 3/5).
   - Include container health checks and shared Docker networking so local end-to-end runs mirror AWS data flow.

3. **Infrastructure Validation Gates (`validate_infra.sh` & `setup.sh`)**
   - Extend `setup.sh` to verify IaC/local-stack prerequisites (`docker`, `docker compose`, `terraform`, `tflint`, `checkov` via system or `uv`, and `lstk`).
   - Update `validate_infra.sh` to default to `iac/`, validate `docker compose config -q`, and verify both stages:
     - **Stage 1 (Static & Security Analysis)**: `terraform fmt -check`, `terraform validate`, `tflint`, and `checkov` (with targeted Phase 6 deferral notes).
     - **Stage 2 (LocalStack & Container Integration Tests)**: `*.tftest.hcl` executed against LocalStack (`lstk tf test`) plus `docker compose` stack smoke tests confirming HAPI FHIR, LocalStack, Glue 5.0 container, and PostgreSQL 16 are healthy and reachable.

---

## Phase 3 Outline: FHIR Ingestion, PySpark OMOP Mapping & Aurora Loading

> *See detailed tasks and exit criteria in [PLAN_PHASE_3.md](./PLAN_PHASE_3.md).*

1. **FHIR R4 Ingestion & Bulk Export (HealthLake / Local HAPI FHIR -> S3)**
   - Ingest Synthea FHIR R4 data into the clinical store (**AWS HealthLake** via `StartFHIRImportJob` in AWS; **HAPI FHIR** container locally).
   - Export FHIR R4 Bulk NDJSON to S3 (**AWS HealthLake** `StartFHIRExportJob` in AWS; **HAPI FHIR** `$export` / sync into **LocalStack S3** locally) so downstream PySpark jobs read from a single uniform S3 NDJSON contract in both environments.

2. **PySpark FHIR R4 -> OMOP CDM v5.4 Transformation (`src/health_it_pipeline/`)**
   - Implement modular PySpark ETL jobs (runnable in AWS Glue and locally in the `amazon/aws-glue-libs` container) driven by the Phase 1 Rabbit-in-a-Hat specification and `docs/ohdsi/fhir_r4_crosswalk.md`:
     - Parse nested FHIR R4 NDJSON resources (`Patient`, `Encounter`, `Condition`, `Observation`, `MedicationRequest`, `Procedure`, `Immunization`, `AllergyIntolerance`, `Practitioner`, `Organization`, `Coverage`).
     - Generate deterministic integer surrogate keys (`person_id`, `visit_occurrence_id`, `provider_id`, `care_site_id`, etc.) from FHIR UUIDs.
     - Load OHDSI Athena vocabularies (SNOMED-CT, LOINC, RxNorm, CVX, ICD-10-CM) and map source codes to standard OMOP `concept_id`s via `"Maps to"` relationships (preserving unmapped codes with `concept_id = 0` and `*_source_value`).
     - Derive `observation_period` from min/max clinical event dates per patient.
   - Validate transformation logic with `pytest` unit/integration tests and `./validate_code.sh`.

3. **Target Warehouse Loading (Amazon Aurora PostgreSQL / Local PostgreSQL 16)**
   - Load transformed OMOP CDM v5.4 DataFrames from PySpark into **Amazon Aurora PostgreSQL** (locally **PostgreSQL 16**) via JDBC/bulk load in referential-integrity order (`location`/`care_site`/`provider` -> `person`/`death`/`observation_period` -> `visit_occurrence` -> clinical event tables).
   - Ensure idempotent load behavior and run automated post-load row-count, schema, and foreign-key integrity checks.

---

## Phase 4 Outline: Pipeline Orchestration & Non-DQD Validation Gates

> *Detailed tasks will be broken out into `PLAN_PHASE_4.md` once Phase 3 is complete.*

1. **AWS Step Functions Orchestration & Terraform Updates (`iac/`)**
   - Update Terraform modules in `iac/` to define an **AWS Step Functions** state machine (Amazon States Language / ASL JSON), an **EventBridge** trigger (schedule or S3 event), and least-privilege IAM execution roles.
   - Connect the Phase 3 stages into a single orchestrated workflow with explicit retries, timeouts, and error-catching states:
     1. Run a **pre-export FHIR validation gate** against HealthLake / local HAPI FHIR (fail fast before export/compute).
     2. Trigger & poll FHIR R4 bulk export (HealthLake / local HAPI FHIR -> S3) and verify non-empty S3 NDJSON output.
     3. Run the PySpark FHIR R4 -> OMOP CDM v5.4 ETL and Aurora/PostgreSQL load.
     4. Execute **post-load OMOP validation gates** before marking the run `SUCCEEDED` (routing failures to a dedicated failure state).
   - Validate IaC changes with `./validate_infra.sh iac` and verify state-machine transitions (happy path + retry/failure paths) locally in **LocalStack Community**.

2. **Non-DQD Validation Gates (`src/` + `tests/`)**
   - **Pre-Export FHIR Gate** (against HealthLake / local HAPI FHIR):
     - Server readiness & version check via `GET /metadata` (`CapabilityStatement`, FHIR R4).
     - Non-zero resource count assertions via `GET /<ResourceType>?_summary=count` (`Patient`, `Encounter`, `Condition`, `Observation`, etc.).
     - Optional sample resource conformance check (e.g., HAPI FHIR `$validate` or required-field checks) prior to starting bulk export.
   - **Post-Load OMOP Gate** (against Aurora PostgreSQL / local PostgreSQL 16):
     - **Reconciliation & Completeness**: Source patient/encounter/clinical record counts match target OMOP `person`, `visit_occurrence`, and clinical event tables within expected bounds.
     - **Referential & Schema Integrity**: Zero orphan foreign keys (`person_id`, `visit_occurrence_id`, `provider_id`, `care_site_id`), required OMOP CDM v5.4 non-null columns populated, and valid temporal bounds (`start_date <= end_date`, events within `observation_period`).
     - **Vocabulary Mapping Coverage**: Measure unmapped concept rates (`concept_id = 0`) per clinical domain against configurable thresholds while confirming `*_source_value` preservation.
     - **Idempotency**: Re-running the orchestrated workflow on the same input produces identical row counts with no duplicate records.

3. **End-to-End Local Run Verification**
   - Execute the complete orchestrated pipeline locally using `docker-compose.yaml` + LocalStack Step Functions and verify both `./validate_code.sh` and `./validate_infra.sh iac` pass.

---

## Phase 5 Outline: OHDSI DataQualityDashboard (DQD) & Achilles Analytics

> *Detailed tasks will be broken out into `PLAN_PHASE_5.md` once Phase 4 is complete.*

1. **Containerized OHDSI R Runner (`docker-compose.yaml` / `scripts/`)**
   - Add a reproducible Dockerized R runner (with `DatabaseConnector`, `DataQualityDashboard`, `Achilles`, and the PostgreSQL JDBC driver) capable of targeting the loaded OMOP CDM v5.4 database (local PostgreSQL 16 or Amazon Aurora PostgreSQL).
   - Provision a dedicated `results` schema alongside the `cdm` schema for DQD and Achilles outputs.

2. **OHDSI DataQualityDashboard (DQD)**
   - Run the OMOP CDM v5.4 DQD check suite covering **Completeness**, **Conformance**, and **Plausibility** across all populated clinical tables.
   - Export DQD JSON results and review check pass rates, feeding any genuine mapping defects back into the Phase 3 PySpark ETL.

3. **OHDSI Achilles Characterization**
   - Execute `Achilles::achilles()` to generate population-level descriptive statistics into `achilles_results` and `achilles_results_dist`.
   - Verify Achilles completes without SQL errors and summarize key cohort characterization metrics.

---

## Phase 6 Outline: HIPAA Compliance & Governance Hardening

> *Detailed tasks will be broken out into `PLAN_PHASE_6.md` once Phase 5 is complete.*

1. **Encryption at Rest & in Transit with AWS KMS (`iac/`)**
   - Provision Customer-Managed Keys (CMKs) with automatic annual key rotation and least-privilege key policies.
   - Enforce KMS encryption across all data stores and logs: S3 buckets (raw FHIR landing, HealthLake export, Glue staging, audit logs), AWS HealthLake datastore, AWS Glue Security Configuration (S3, CloudWatch logs, job bookmarks), and Amazon Aurora PostgreSQL (cluster storage & backups).
   - Enforce encryption in transit via S3 `aws:SecureTransport` deny policies and Aurora `rds.force_ssl = 1`.

2. **Fine-Grained Data Lake Governance with AWS Lake Formation (`iac/`)**
   - Register S3 data lake locations and Glue Data Catalog databases/tables under **AWS Lake Formation**.
   - Revoke default `IAMAllowedPrincipals` super-permissions and configure least-privilege, tag-based (LF-TBAC) or column/row-level grants separating direct PHI identifiers from analytics/ETL roles.

3. **Immutable Audit Trail with AWS CloudTrail (`iac/`)**
   - Provision a multi-region **AWS CloudTrail** trail with log file integrity validation and KMS encryption delivering to a dedicated, locked-down S3 audit bucket (public-access blocked, versioning & retention/Object Lock configured).
   - Enable S3 data events on PHI buckets and CloudWatch Logs streaming for auditability of all control-plane and data-plane access.

4. **HIPAA IaC Security Verification (`validate_infra.sh`)**
   - Validate KMS and CloudTrail Terraform definitions locally in LocalStack where supported, and validate AWS-only governance resources (Lake Formation, HealthLake KMS bindings, Aurora SSL/private networking) statically via `terraform validate`, `tflint`, and strict **Checkov** security/compliance checks with zero unmitigated high/critical findings.
