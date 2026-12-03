# health-it-pipeline

An end-to-end **HL7 FHIR R4 to OMOP CDM v5.4** clinical data pipeline built as a learning project using AWS managed services in production and a containerized local validation stack.

- **AWS Target Stack**: AWS HealthLake -> Amazon S3 -> AWS Glue (PySpark) -> Amazon Aurora PostgreSQL (OMOP CDM v5.4), orchestrated by AWS Step Functions & EventBridge and hardened with AWS Lake Formation, AWS KMS, and AWS CloudTrail.
- **Local Validation Stack**: LocalStack Community (S3, IAM, Step Functions, STS) + Docker Compose containers for HAPI FHIR R4 (HealthLake stand-in), AWS Glue 5.0 PySpark (`public.ecr.aws/glue/aws-glue-libs:5`), PostgreSQL 16 (Aurora stand-in with OMOP CDM v5.4 DDL), and OHDSI R analytics (DQD & Achilles in Phase 5).

---

## Planning & Execution Workflow

This project is developed incrementally across six planned phases documented under `.agents/skills/executor-agent/references/`:

- **Master Roadmap**: [PLAN.md](./.agents/skills/executor-agent/references/PLAN.md)
- **Completed Phase 1 Plan**: [PLAN_PHASE_1.md](./.agents/skills/executor-agent/references/PLAN_PHASE_1.md)
- **Completed Phase 2 Plan**: [PLAN_PHASE_2.md](./.agents/skills/executor-agent/references/PLAN_PHASE_2.md)
- **Completed Phase 3 Plan**: [PLAN_PHASE_3.md](./.agents/skills/executor-agent/references/PLAN_PHASE_3.md)

| Phase | Status | Focus |
| :--- | :--- | :--- |
| **Phase 1** | **Completed** | Environment preflight (`setup.sh`), Synthea dual export (FHIR R4 Bulk NDJSON + CSV), OHDSI WhiteRabbit profiling, and Rabbit-in-a-Hat OMOP CDM v5.4 mapping + FHIR R4 crosswalk |
| **Phase 2** | **Completed** | AWS Terraform IaC (`iac/`), LocalStack Community + `docker-compose.yaml` local validation stack (HAPI FHIR R4, Glue 5.0 PySpark, PostgreSQL 16 with OMOP CDM v5.4 DDL), and infrastructure validation gates (`validate_infra.sh`) |
| **Phase 3** | **Completed** | HealthLake / HAPI FHIR ingestion & S3 export, Safe Harbor PySpark FHIR R4 -> OMOP CDM v5.4 transformation (with OHDSI Athena vocabularies), Aurora / PostgreSQL 16 loading, and Glue/IAM Terraform updates |
| **Phase 4** | Upcoming | AWS Step Functions + EventBridge orchestration (`iac/` updates) with pre-export FHIR and post-load OMOP validation gates |
| **Phase 5** | Upcoming | OHDSI DataQualityDashboard (DQD) conformance/plausibility checks and Achilles population characterization |
| **Phase 6** | Upcoming | HIPAA compliance & governance hardening in Terraform (`iac/`): AWS KMS, AWS Lake Formation, and AWS CloudTrail |

---

## Phase 1: Synthetic Data & OHDSI Assessment

### Prerequisites
- **Java 17 LTS** (Eclipse Temurin recommended via SDKMAN; see `.sdkmanrc`)
- **`uv`** and **Python 3.11** (aligned with AWS Glue 5.0; see `.python-version` and `pyproject.toml`)

### Reproducing Phase 1 Locally

```bash
# 1. Verify Java 17 & uv/Python, sync .venv, and download SHA-256 verified Synthea v4.0.0 & WhiteRabbit v1.0.0
./setup.sh

# 2. Generate deterministic cohort (default: 1000 alive patients, seed 42, Massachusetts)
#    Outputs FHIR R4 Bulk NDJSON (data/synthea/fhir/) and native CSVs (data/synthea/csv/)
./scripts/generate_synthea.sh

# 3. Profile Synthea CSVs with OHDSI WhiteRabbit CLI -> docs/ohdsi/ScanReport.xlsx
./scripts/run_whiterabbit.sh

# 4. Run full code quality, SAST, dependency audit, and data integrity test gates
./validate_code.sh
```

To open or edit the OHDSI mapping interactively:
```bash
./tools/WhiteRabbit/bin/rabbitInAHat
```

### Phase 1 OHDSI Deliverables (`docs/ohdsi/`)
- [ScanReport.xlsx](./docs/ohdsi/ScanReport.xlsx) — WhiteRabbit v1.0.0 profiling report across 16 Synthea CSV tables
- [profiling_notes.md](./docs/ohdsi/profiling_notes.md) — Cohort row counts, null rates, observed coding systems (Athena vocabularies), and FHIR/CSV anomalies
- [fhir_r4_crosswalk.md](./docs/ohdsi/fhir_r4_crosswalk.md) — Field-level Synthea CSV <-> OMOP CDM v5.4 <-> FHIR R4 JSONPath crosswalk
- [synthea_to_omop_v54.json.gz](./docs/ohdsi/synthea_to_omop_v54.json.gz) — Editable Rabbit-in-a-Hat OMOP CDM v5.4 mapping project
- [etl_spec.docx](./docs/ohdsi/etl_spec.docx) — Exported Rabbit-in-a-Hat ETL specification document

---

## Phase 2: Infrastructure & Local Validation Stack

### Additional Prerequisites
- **Docker Desktop** (with Compose v2)
- **Terraform** (`>= 1.10, < 2.0`), **TFLint**, **LocalStack CLI (`lstk`)**, and **Checkov** (pinned and run automatically via `uvx` on Python 3.12)
- Run `./setup.sh` to verify all Phase 1 and Phase 2 tools in one command.

### Running & Validating the Local Stack

```bash
# 1. Start the pinned local validation stack (LocalStack, HAPI FHIR R4, PostgreSQL 16 + OMOP CDM v5.4 DDL, Glue 5.0 PySpark)
docker compose up -d --wait

# 2. Run Stage 1 (Compose config, terraform fmt/validate, tflint, checkov)
#    and Stage 2 (LocalStack Terraform integration tests via lstk tf test + live container smoke tests)
./validate_infra.sh iac

# 3. Tear down local containers when finished (add -v to reset the PostgreSQL data volume)
docker compose down
```

### Phase 2 Deliverables & Safeguards
- **Modular AWS Terraform IaC (`iac/`)**: Single root module (`iac/main.tf`) composing LocalStack-compatible modules (`storage`, `iam`) and AWS-only modules (`networking`, `healthlake` via CloudFormation, `glue`, `aurora`) gated by `var.enable_aws_only_resources` (default `true`; overridden to `false` in `iac/tests/localstack.tftest.hcl`).
- **Workstation Fail-Closed & CI/CD Separation**: `iac/variables.tf` defaults `allowed_account_ids = ["000000000000"]` (LocalStack's fixed account ID) so accidental local runs cannot target a live AWS account. PR/push validation runs offline/locally via [.github/workflows/ci.yml](./.github/workflows/ci.yml), while live AWS `plan`/`apply`/`destroy` runs exclusively via [.github/workflows/deploy-aws.yml](./.github/workflows/deploy-aws.yml) using GitHub OIDC and a CI-injected remote S3 backend.
- **OMOP CDM v5.4 SQL Bootstrap (`sql/omop_cdm_v54/`)**: Creates `cdm` and `results` schemas and loads vendored OHDSI `CommonDataModel` v5.4.1 PostgreSQL table DDL on container startup, with deferred PKs, FKs, indexes, and `cdm_source` metadata seeding under `sql/omop_cdm_v54/post_load/` for Phase 3/5.
- **Deferred HIPAA Controls**: Phase 6-deferred Checkov skips (KMS CMKs, Lake Formation, CloudTrail, VPC Flow Logs, Aurora SSL/audit hardening) are explicitly annotated inline and tracked in [notes/004-phase-2-deferred-hipaa-and-infra.md](./notes/004-phase-2-deferred-hipaa-and-infra.md).

---

## Phase 3: FHIR Ingestion, Safe Harbor PySpark ETL & Warehouse Loading

See [docs/ohdsi/athena_vocabularies.md](./docs/ohdsi/athena_vocabularies.md) for the step-by-step OHDSI Athena download and placement guide, and [notes/005-phase-3-etl-decisions.md](./notes/005-phase-3-etl-decisions.md) for Safe Harbor and runtime design decisions.

### Running Phase 3 Locally

```bash
# 1. Start the local validation stack
docker compose up -d --wait

# 2. Load OHDSI Athena vocabularies into PostgreSQL 16 + LocalStack S3 Parquet
#    Use --use-fixtures for the compact checked-in test fixture, or omit to load data/athena/
./scripts/load_athena_vocab.sh --use-fixtures

# 3. Ingest a bounded Synthea FHIR R4 cohort into HAPI FHIR -> $export -> LocalStack S3
#    (Add --direct-s3 to upload the full data/synthea/fhir/ cohort directly to LocalStack S3)
./scripts/run_fhir_export.sh --max-patients 25

# 4. Run the AWS Glue 5.0 Safe Harbor PySpark ETL -> PostgreSQL 16 + post-load PK/FK/index/cdm_source
./scripts/run_etl_local.sh

# 5. Run all code + Spark unit tests and full infrastructure + E2E gates
./validate_code.sh
./validate_infra.sh iac
```

---

## OHDSI Athena Vocabularies (Phase 3 Prerequisite)

Mapping FHIR R4 clinical codes to standard OMOP CDM v5.4 `concept_id`s requires the **OHDSI Athena** vocabulary bundle. Because full Athena bundles are 3–6+ GB unzipped and subject to clinical terminology redistribution licenses (SNOMED-CT, LOINC, ICD-10-CM, CDT), `data/athena/` is **gitignored**. Automated unit tests and CI use a compact checked-in fixture under `tests/fixtures/athena/`, while full local runs load from `data/athena/`.

### Downloading & Placing the Athena Bundle

1. Register or sign in for a free account at **https://athena.ohdsi.org/**.
2. Go to **Download** and select the vocabularies observed in [docs/ohdsi/profiling_notes.md](./docs/ohdsi/profiling_notes.md):
   - **Keep all default core OMOP vocabularies checked** (`Domain`, `Vocabulary`, `Concept Class`, `Relationship`, `OMOP Extension`, `Type Concept`, `Gender`, `Race`, `Ethnicity`, `Visit`, `UCUM`).
   - **Select additional clinical vocabularies**: `SNOMED`, `LOINC`, `RxNorm`, `CVX`, `ICD10CM` (and `ICD10`), and `NUCC`.
   - *(Optional / license-gated)*: `CDT` (dental procedures) and `CPT4` require separate ADA/UMLS license approvals on Athena. If omitted, dental `CDT` procedures gracefully fall back to `procedure_concept_id = 0` with `procedure_source_value` preserved.
3. Click **Download Vocabularies**, wait for the Athena email notification, and download the `.zip` archive.
4. Extract the `.zip` directly into `data/athena/` at the repository root:

```bash
mkdir -p data/athena
unzip ~/Downloads/vocabulary_download_v5_*.zip -d data/athena
```

5. Confirm the extracted files sit directly under `data/athena/` (`CONCEPT.csv`, `CONCEPT_RELATIONSHIP.csv`, `CONCEPT_ANCESTOR.csv`, `VOCABULARY.csv`, `DOMAIN.csv`, `CONCEPT_CLASS.csv`, `RELATIONSHIP.csv`, `CONCEPT_SYNONYM.csv`, `DRUG_STRENGTH.csv`), then run `./scripts/load_athena_vocab.sh` (or `./scripts/load_athena_vocab.sh --use-fixtures` for the compact test fixture) to load them into PostgreSQL 16 and stage Parquet lookup tables to S3.

---

### Agent-Assisted Execution & Review

Each phase follows a two-step **Executor -> Critic** workflow defined in `.agents/skills/`:

1. **Execution ([executor-agent](./.agents/skills/executor-agent/SKILL.md))**: Implements a single Phase strictly according to `PLAN.md` and `PLAN_PHASE_<N>.md`, running the appropriate quality gates (`./validate_code.sh`, `./validate_infra.sh`) for all code and infrastructure changes.
2. **Independent Critique ([critic-agent](./.agents/skills/critic-agent/SKILL.md))**: Runs in a fresh, isolated context with only the Phase number `<N>`—independently auditing the git diff, plan adherence, FHIR/OMOP data integrity, and security posture, and re-running validation gates directly.

---

## Repository Notes (`notes/`)

The `notes/` directory serves as an informal engineering journal (almost like a blog) for miscellaneous information captured during execution—design trade-offs, tool quirks, OHDSI/FHIR learnings, troubleshooting notes, and observations that don't belong in formal code or IaC documentation.

---

## Key Directories

- `config/` — Versioned tool configurations (`synthea/synthea.properties`, `whiterabbit/WhiteRabbit.ini`)
- `scripts/` — Bash runners for data generation, profiling, vocabulary loading, FHIR export, and local Glue ETL (`generate_synthea.sh`, `run_whiterabbit.sh`, `load_athena_vocab.sh`, `run_fhir_export.sh`, `run_etl_local.sh`)
- `docs/ohdsi/` — WhiteRabbit scan report, profiling notes, FHIR R4 crosswalk, and Rabbit-in-a-Hat mapping artifacts
- `src/` — Python & PySpark pipeline code (`health_it_pipeline`)
- `tests/` — Automated unit, data integrity, and live local stack smoke tests (`pytest`, `@pytest.mark.infra`)
- `iac/` — Modular Terraform infrastructure definitions (`modules/`, `tests/localstack.tftest.hcl`) for AWS & LocalStack validation
- `sql/omop_cdm_v54/` — Vendored OHDSI OMOP CDM v5.4.1 PostgreSQL DDL (`01_create_schemas.sql`, `02_omop_cdm_v54_ddl.sql`) and deferred `post_load/` constraints/indexes/seeding
- `docker-compose.yaml` / `.env.example` — Pinned local validation stack (LocalStack, HAPI FHIR R4, PostgreSQL 16, AWS Glue 5.0 PySpark)
- `.github/workflows/` — CI local-stack validation (`ci.yml`) and OIDC-gated live AWS deployment (`deploy-aws.yml`)
- `data/` — Local synthetic data & vocabulary workspace (`data/synthea/` and `data/athena/` are gitignored)
- `tools/` — Downloaded, checksum-verified Java binaries (`synthea`, `WhiteRabbit`; gitignored)
- `notes/` — Running project journal / miscellaneous notes during execution
- `.agents/skills/` — `executor-agent` (with `references/PLAN*.md`) and `critic-agent` skill definitions
- `setup.sh` / `validate_code.sh` / `validate_infra.sh` — Environment preflight and automated code, security, and infrastructure validation gates
