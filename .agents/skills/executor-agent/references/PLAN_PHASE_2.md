# Health IT Pipeline — Phase 2: Infrastructure & Local Validation Stack

> **Parent Index**: [PLAN.md](./PLAN.md)

## Objectives

1. Extend `setup.sh` and `.gitignore` to validate the Phase 2 IaC/container toolchain (`docker`, `terraform`, `tflint`, `checkov`, `lstk`) and keep Terraform state, `.env` files, and future OHDSI Athena vocabularies out of Git.
2. Author modular AWS Infrastructure as Code (`iac/`) using a **single root module** (`iac/main.tf` + `iac/modules/*`) controlled by `var.enable_aws_only_resources` (`default = true` for AWS deployment and static analysis; overridden to `false` inside `iac/tests/localstack.tftest.hcl` for LocalStack integration tests) and fail-closed `var.allowed_account_ids` (`default = ["000000000000"]` for LocalStack-only) so local workstations can never accidentally deploy to live AWS while GitHub Actions CI/CD deploys cleanly.
3. Bootstrap **OMOP CDM v5.4** DDL scripts (`sql/omop_cdm_v54/`) following standard OHDSI schema lifecycle practice: table DDL loaded on PostgreSQL startup, with heavy primary keys, foreign keys, indexes, and `cdm_source` seeding separated into post-load scripts for Phase 3/5.
4. Build a reproducible local pipeline & validation stack (`docker-compose.yaml` + `.dockerignore` + `.env.example`) with **pinned container images** for LocalStack Community, HAPI FHIR R4, AWS Glue 5.0 PySpark, and PostgreSQL 16.
5. Update `validate_infra.sh` (which is a mutable gate script, not the source of truth) to default to `iac/`, validate Compose configuration, run Stage 1 static/security analysis (`fmt`, `validate`, `tflint`, `checkov` — zero AWS API calls, nothing provisioned), and run Stage 2 LocalStack Terraform tests (`lstk tf test` with ambient AWS credentials scrubbed) plus container stack smoke tests, wired into GitHub Actions CI/CD (`.github/workflows/ci.yml` and `.github/workflows/deploy-aws.yml`).

---

## Scope Boundaries & Phase 6 Deferrals

To prevent premature scope creep while keeping `checkov` fail-closed:

- **In Scope (Phase 2)**:
  - AWS Terraform modules: `storage` (S3 buckets), `iam` (least-privilege roles/policies), `networking` (VPC/private subnets/security groups), `healthlake` (`aws_cloudformation_stack` wrapping `AWS::HealthLake::FHIRDatastore` using the existing `hashicorp/aws` provider), `glue` (Glue Data Catalog database + PySpark ETL job stub), and `aurora` (Aurora PostgreSQL 16 cluster configured for OMOP CDM v5.4).
  - Baseline cloud security: S3 public-access blocks, S3 versioning, default SSE-S3 encryption, least-privilege IAM, private Aurora subnets, and Aurora `storage_encrypted = true`.
  - LocalStack `SERVICES` includes `stepfunctions` now so the local container is ready for Phase 4.
- **Explicitly Deferred to Phase 4**:
  - AWS Step Functions state machine (ASL JSON) and EventBridge trigger Terraform module (`iac/modules/orchestration`).
- **Explicitly Deferred to Phase 6 (HIPAA Compliance & Governance Hardening)**:
  - Customer-Managed KMS Keys (CMKs), automatic key rotation, and KMS bindings across S3, HealthLake, Glue Security Configurations, and Aurora.
  - S3 server access logging / dedicated immutable audit bucket, S3 `aws:SecureTransport` policy hardening, and Aurora `rds.force_ssl = 1` / enhanced audit logging.
  - AWS Lake Formation data lake registration and fine-grained grants.
  - AWS CloudTrail multi-region trail + S3 data events.
  - **Checkov & `validate_infra.sh` Note**: Any `checkov` checks corresponding to the Phase 6 controls above must be suppressed with explicit, targeted `# checkov:skip=<CHECK_ID>:Deferred to Phase 6 (HIPAA hardening)` comments (never blanket skips) and tracked in a Phase 2 note so Phase 6 removes those skips and tightens `validate_infra.sh`.
- **Workstation & AWS Cost Guardrails**:
  - **GitHub Actions-Only Live Deployment**: Never run `terraform apply` against a live AWS account from a developer workstation. Terraform defaults `allowed_account_ids = ["000000000000"]` (LocalStack's fixed account ID) so accidental local runs fail closed; live AWS deployments occur exclusively via `.github/workflows/deploy-aws.yml` using GitHub OIDC and `TF_VAR_allowed_account_ids`.
  - **Cost Guardrail**: Never leave live AWS resources running idle (HealthLake, Aurora PostgreSQL, and NAT Gateways incur ongoing hourly/monthly charges). Day-to-day validation runs strictly against LocalStack and `docker-compose.yaml`, and `deploy-aws.yml` supports explicit `destroy` runs for tearing down temporary AWS environments.

---

## Target Repository Layout (Phase 2)

```text
health-it-pipeline/
├── .github/
│   └── workflows/
│       ├── ci.yml                              # PR/push validation: validate_code.sh + validate_infra.sh iac (no AWS creds)
│       └── deploy-aws.yml                      # Manual/gated AWS deployment via GitHub Actions OIDC + TF_VAR_allowed_account_ids
├── setup.sh                                    # Extended preflight: Phase 1 + Docker/Terraform/tflint/checkov/lstk
├── validate_infra.sh                           # Updated default TF_DIR=iac + Compose config + Stage 1 & Stage 2 gates
├── docker-compose.yaml                         # Pinned LocalStack, HAPI FHIR R4, Glue 5.0 PySpark, PostgreSQL 16
├── .dockerignore                               # Exclude .git, .venv, data/, tools/, iac/.terraform/, docs/
├── .env.example                                # Non-secret local stack defaults (copy to gitignored .env if overriding)
├── .gitignore                                  # Added Terraform state/cache, .env, and data/athena/
├── sql/
│   └── omop_cdm_v54/
│       ├── 01_create_schemas.sql               # Creates `cdm` and `results` schemas
│       ├── 02_omop_cdm_v54_ddl.sql             # Pinned OHDSI CommonDataModel v5.4 PostgreSQL table DDL (initdb)
│       └── post_load/
│           ├── omop_cdm_v54_primary_keys.sql   # Deferred PKs (invoked in Phase 3 after bulk load)
│           ├── omop_cdm_v54_constraints.sql    # Deferred FKs (invoked in Phase 3 after bulk load)
│           ├── omop_cdm_v54_indices.sql        # Deferred indexes (invoked in Phase 3 after bulk load)
│           └── seed_cdm_source.sql             # Template for cdm_source metadata (required by Phase 5 DQD/Achilles)
├── iac/
│   ├── .tflint.hcl                             # TFLint AWS ruleset config
│   ├── versions.tf                             # Pinned Terraform & hashicorp/aws provider versions (S3 backend injected CI-only in deploy-aws.yml)
│   ├── providers.tf                            # AWS provider config with allowed_account_ids = var.allowed_account_ids
│   ├── variables.tf                            # Shared variables: enable_aws_only_resources (default = true), allowed_account_ids (default = ["000000000000"])
│   ├── main.tf                                 # Root composition of iac/modules/*
│   ├── outputs.tf                              # Bucket names, IAM ARNs, and conditional AWS-only outputs
│   ├── modules/
│   │   ├── storage/                            # S3 buckets: raw-fhir, healthlake-export, glue-assets
│   │   ├── iam/                                # Least-privilege HealthLake export & Glue ETL roles/policies
│   │   ├── networking/                         # VPC, private subnets, DB/Glue security groups (AWS-only)
│   │   ├── healthlake/                         # aws_cloudformation_stack -> AWS::HealthLake::FHIRDatastore (AWS-only)
│   │   ├── glue/                               # Glue Data Catalog DB + PySpark ETL job stub (AWS-only)
│   │   └── aurora/                             # Aurora PostgreSQL 16 cluster for OMOP CDM v5.4 (AWS-only)
│   └── tests/
│       └── localstack.tftest.hcl               # Native Terraform tests (enable_aws_only_resources = false) via lstk tf test
├── tests/
│   ├── test_synthea_output.py                  # Existing Phase 1 tests
│   └── test_infra_stack.py                     # Automated local stack smoke tests (marked/runnable against live Compose)
└── notes/
    ├── 003-phase-2-aws-safeguards-and-cicd.md  # Workstation fail-closed guardrails & GitHub Actions CI/CD separation
    └── 004-phase-2-deferred-hipaa-and-infra.md # Documented Phase 6 Checkov skips & validate_infra.sh follow-ups
```

---

## Step 2.0: Toolchain Preflight & Git Hygiene (`setup.sh`, `.gitignore`)

Extend the root preflight script and `.gitignore` so Phase 2 tools are checked consistently and sensitive/ephemeral artifacts are never committed.

**Tasks:**
- [x] Extend `setup.sh` to verify Phase 2 CLI prerequisites (fail fast with actionable macOS/Homebrew install instructions if missing):
  - `docker` and `docker compose version`
  - `terraform` (`terraform version`)
  - `tflint` (`tflint --version`)
  - `checkov` — accept **either** a system `checkov` binary on `PATH` **or** `uv`/`uvx`-managed `checkov` (so whichever installation method is active works seamlessly).
  - `lstk` (`lstk --version`)
- [x] Update `.gitignore` to exclude:
  - Terraform working directories & state: `.terraform/`, `*.tfstate`, `*.tfstate.*`, `*.tfvars`, `crash.log`, `override.tf`, `override.tf.json`, `*_override.tf`, `*_override.tf.json` (keep `.terraform.lock.hcl` tracked for reproducible provider versions).
  - Future OHDSI Athena vocabulary bundles (`data/athena/`).
  - Confirm `.env` remains gitignored while `.env.example` is tracked.

---

## Step 2.1: Modular AWS Terraform IaC (`iac/`)

Implement the single-root, modular Terraform configuration for the AWS target stack with clean test-vs-deploy control.

**Tasks:**
- [x] Remove `iac/.gitkeep` once Terraform files are added.
- [x] Create root configuration files in `iac/`:
  - `versions.tf`: Pin `required_version` and `hashicorp/aws` (`~> 5.x` or current major version matching installed Terraform/provider) — single AWS provider only (no `awscc`). Keep the remote `backend "s3" {}` declaration CI-only (injected as `iac/backend.tf` by `.github/workflows/deploy-aws.yml` right before `terraform init -backend-config=...`) so local Stage 1 (`terraform init -backend=false`) and Stage 2 (`terraform init` + `lstk tf test`) use ephemeral local state without touching AWS S3.
  - `providers.tf`: Configure `aws` provider with `allowed_account_ids = var.allowed_account_ids` and default tags (`Project = "health-it-pipeline"`, `ManagedBy = "terraform"`, `Environment = var.environment`).
  - `variables.tf`: Define `project_name`, `environment` (default `"dev"`), `aws_region` (default `"us-east-1"`), `enable_aws_only_resources` (`type = bool`, **`default = true`** so CI static checks and AWS deployments always include the full stack by default), `allowed_account_ids` (`type = list(string)`, **`default = ["000000000000"]`** — LocalStack's fixed account ID, causing any accidental workstation `terraform plan`/`apply` against live AWS to fail closed while `.github/workflows/deploy-aws.yml` overrides it via `TF_VAR_allowed_account_ids`), and non-secret sizing/config variables. Never hardcode database passwords or AWS credentials in `.tf` files (use `manage_master_user_password = true` on Aurora or sensitive variables without hardcoded literals).
  - `.tflint.hcl`: Enable the `aws` plugin ruleset and standard Terraform linting rules.
- [x] Implement LocalStack-compatible modules (always active):
  - `iac/modules/storage/`: Three S3 buckets (`raw-fhir`, `healthlake-export`, `glue-assets`) with `aws_s3_bucket_public_access_block` (all 4 flags `true`), `aws_s3_bucket_versioning`, and `aws_s3_bucket_server_side_encryption_configuration` (AES256 baseline; KMS CMK deferred to Phase 6).
  - `iac/modules/iam/`: Least-privilege IAM roles and policies for:
    - HealthLake import/export service role (scoped to `raw-fhir` and `healthlake-export` bucket ARNs — no `*:*`).
    - AWS Glue ETL execution role (scoped to `healthlake-export` read, `glue-assets` read/write, and Glue/CloudWatch baseline permissions).
- [x] Implement AWS-only modules (gated in `iac/main.tf` via `count = var.enable_aws_only_resources ? 1 : 0`):
  - `iac/modules/networking/`: VPC, private subnets across 2 AZs, DB subnet group, and least-privilege security groups for Aurora PostgreSQL (port 5432 restricted to Glue SG) and Glue ENIs.
  - `iac/modules/healthlake/`: `aws_cloudformation_stack` deploying `AWS::HealthLake::FHIRDatastore` (`DatastoreTypeVersion: R4`, `PreloadDataConfig` omitted/empty) using the existing `hashicorp/aws` provider.
  - `iac/modules/glue/`: `aws_glue_catalog_database` (`omop_cdm_v54`) + `aws_glue_job` stub (`glue_version = "5.0"`, `worker_type = "G.1X"`, `script_location` pointing to `s3://<glue-assets>/scripts/fhir_to_omop.py`).
  - `iac/modules/aurora/`: `aws_rds_cluster` (`engine = "aurora-postgresql"`, `engine_version` 16.x, `database_name = "omop"`, `storage_encrypted = true`, `manage_master_user_password = true`, private subnets) + `aws_rds_cluster_instance`.
- [x] Annotate any Phase 6-deferred Checkov findings with explicit, targeted `# checkov:skip=<ID>:Deferred to Phase 6 (HIPAA hardening)` comments and document every skipped check in `notes/004-phase-2-deferred-hipaa-and-infra.md`.
- [x] Write native Terraform integration tests in `iac/tests/localstack.tftest.hcl`:
  - Set `variables { enable_aws_only_resources = false }` inside the test file so `lstk tf test` exercises S3 + IAM creation cleanly against LocalStack without modifying root defaults.
  - Assert all 3 S3 buckets exist with public-access blocks and versioning enabled, and IAM roles/policies are created with expected names/ARNs.

---

## Step 2.2: OMOP CDM v5.4 PostgreSQL DDL Bootstrap (`sql/omop_cdm_v54/`)

Prepare the official OHDSI OMOP CDM v5.4 PostgreSQL schema scripts, split into pre-load DDL and post-load constraints/indexes per `notes/001-planning-gaps-and-considerations.md`.

**Tasks:**
- [x] Create `sql/omop_cdm_v54/01_create_schemas.sql` to create `cdm` (OMOP clinical & vocabulary tables) and `results` (reserved for Phase 5 DQD & Achilles) schemas idempotently (`CREATE SCHEMA IF NOT EXISTS`).
- [x] Vendor the official pinned **OHDSI `CommonDataModel` v5.4** PostgreSQL DDL into `sql/omop_cdm_v54/02_omop_cdm_v54_ddl.sql` (targeting schema `cdm`, with header comment citing the exact upstream OHDSI release tag/URL).
- [x] Store the corresponding post-load scripts under `sql/omop_cdm_v54/post_load/`:
  - `omop_cdm_v54_primary_keys.sql`
  - `omop_cdm_v54_constraints.sql`
  - `omop_cdm_v54_indices.sql`
  - `seed_cdm_source.sql` (parameterized/documented template inserting the required `cdm.cdm_source` metadata row for OMOP CDM `v5.4`, to be executed in Phase 3/5).

---

## Step 2.3: Local Pipeline & Validation Stack (`docker-compose.yaml`, `.dockerignore`, `.env.example`)

Define the containerized local validation stack mirroring the AWS data flow.

> **Why Container Images Are Pinned**: Every service in `docker-compose.yaml` MUST use an explicit, pinned image tag (never `:latest`). Pinning prevents silent breaking upgrades to FHIR API behavior, LocalStack AWS emulation, PostgreSQL wire/SQL defaults, or Spark/Java runtimes, improves supply-chain reproducibility, and satisfies `critic-agent` container security checks. In particular, AWS Glue is pinned to `glue_libs_5.0.0_image_01` because Glue 5.0 bundles **Spark 3.5 + Java 17 + Python 3.11**, matching our repository's Java 17 convention (and running with `platform: linux/amd64` for Apple Silicon compatibility).

**Tasks:**
- [x] Populate `.dockerignore` to exclude `.git`, `.venv`, `__pycache__`, `data/synthea/`, `data/athena/`, `tools/`, `iac/.terraform/`, `docs/`, and `.env`.
- [x] Create `.env.example` with non-secret local defaults (`POSTGRES_DB=omop`, `POSTGRES_USER=omop_admin`, `POSTGRES_PASSWORD=localdev_omop_change_me`, `AWS_DEFAULT_REGION=us-east-1`, `AWS_ACCESS_KEY_ID=test`, `AWS_SECRET_ACCESS_KEY=test`, service ports) and reference `${VAR:-default}` in `docker-compose.yaml` so zero credentials are hardcoded.
- [x] Author `docker-compose.yaml` on a shared bridge network (`health-it-net`) with health checks for all services:
  - **`localstack`**: `localstack/localstack:<pinned-community-tag>` with `SERVICES=s3,iam,stepfunctions,sts`, port `4566`, and `/_localstack/health` healthcheck.
  - **`hapi-fhir`**: `hapiproject/hapi:<pinned-tag>` configured for **FHIR R4** (`hapi.fhir.fhir_version=R4`) with bulk export (`hapi.fhir.bulk_export_enabled=true`) enabled for Phase 3, port `8080`, and `GET /fhir/metadata` healthcheck.
  - **`postgres`**: `postgres:16.<pinned>-alpine` mounted with `./sql/omop_cdm_v54/01_create_schemas.sql` and `./sql/omop_cdm_v54/02_omop_cdm_v54_ddl.sql` into `/docker-entrypoint-initdb.d/` (read-only), named volume for data persistence, port `5432`, and `pg_isready` healthcheck.
  - **`glue`**: `public.ecr.aws/glue/aws-glue-libs:glue_libs_5.0.0_image_01` with `platform: linux/amd64`, environment variables wired to LocalStack S3 (`http://localstack:4566`) and PostgreSQL (`postgres:5432`), workspace mounts (`./src:/home/hadoop/workspace/src:ro`, `./data:/home/hadoop/workspace/data`), and an idle entrypoint (`sleep infinity` or interactive shell override) so `docker compose exec glue spark-submit ...` works cleanly.

---

## Step 2.4: Infrastructure Validation Gates & Smoke Tests (`validate_infra.sh`, `tests/test_infra_stack.py`)

Update `validate_infra.sh` to reflect `iac/` as the source of truth and add automated smoke tests for the containerized stack.

**Tasks:**
- [x] Update `validate_infra.sh`:
  - Change default directory from `infra` to `iac`: `TF_DIR="${1:-iac}"`.
  - Add `docker compose config -q` validation in Stage 1.
  - Stage 1 (Static & Security Analysis):
    - `terraform -chdir="$TF_DIR" fmt -check -recursive`
    - `terraform -chdir="$TF_DIR" init -backend=false -input=false`
    - `terraform -chdir="$TF_DIR" validate`
    - `tflint --chdir="$TF_DIR" --init` and `tflint --chdir="$TF_DIR" --minimum-failure-severity=error`
    - `checkov -d "$TF_DIR" --framework terraform --quiet --compact` (resolving system `checkov` or `uv`/`uvx` fallback cleanly, failing closed if unavailable).
  - Stage 2 (LocalStack & Container Integration Tests):
    - Verify LocalStack is reachable at `http://localhost:4566/_localstack/health` (failing fast if not running) and scrub ambient developer AWS credentials (`env -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_PROFILE -u AWS_SESSION_TOKEN -u AWS_SHARED_CREDENTIALS_FILE -u AWS_CONFIG_FILE`) before running `terraform init -input=false` and `lstk tf test -verbose` inside `$TF_DIR`.
    - Run local stack smoke tests confirming HAPI FHIR, LocalStack, PostgreSQL 16 (with OMOP CDM v5.4 tables), and the Glue 5.0 container are healthy and reachable.
- [x] Add `tests/test_infra_stack.py` (using a pytest marker such as `@pytest.mark.infra` or env-gated only when stack is up — while ensuring `./validate_code.sh` still passes cleanly when Docker containers are stopped, and `./validate_infra.sh iac` runs the full live stack smoke tests unconditionally!):
  - **LocalStack**: `GET http://localhost:4566/_localstack/health` reports `s3`, `iam`, `stepfunctions` running.
  - **HAPI FHIR**: `GET http://localhost:8080/fhir/metadata` returns HTTP 200 with `resourceType == "CapabilityStatement"` and `fhirVersion` starting with `"4.0"`.
  - **PostgreSQL 16**: Query `information_schema.tables` confirming `cdm` schema contains core OMOP CDM v5.4 tables (`person`, `death`, `location`, `care_site`, `provider`, `observation_period`, `visit_occurrence`, `condition_occurrence`, `drug_exposure`, `procedure_occurrence`, `measurement`, `observation`, `payer_plan_period`, `concept`, `concept_relationship`, `cdm_source`) and `results` schema exists.
  - **Glue 5.0 Container**: `docker compose exec -T glue spark-submit --version` succeeds and reports Spark 3.5 / Java 17.
- [x] Create `notes/004-phase-2-deferred-hipaa-and-infra.md` documenting:
  - Every `# checkov:skip` annotation added for Phase 6-deferred HIPAA controls.
  - Exact follow-up updates required in `validate_infra.sh` and `iac/` during Phase 6.

---

## Phase 2 Exit Criteria & Verification Gates

Before transitioning to Phase 3 (FHIR Ingestion, PySpark OMOP Mapping & Aurora Loading), verify all items below:

- [x] `./setup.sh` exits `0` cleanly on macOS, verifying Phase 1 tools (Java 17, `uv`/Python, Synthea, WhiteRabbit) plus Phase 2 tools (`docker`, `docker compose`, `terraform`, `tflint`, `checkov` [system or `uv`], `lstk`).
- [x] `bash -n setup.sh validate_infra.sh` passes cleanly.
- [x] `docker compose config -q` exits `0` with pinned image tags (no `:latest`) and no hardcoded secrets.
- [x] `./validate_infra.sh iac` exits `0` end-to-end:
  - Stage 1 passes: `terraform fmt -check`, `terraform validate`, `tflint`, `checkov` (0 unmitigated findings; only documented Phase 6 skips).
  - Stage 2 passes: `lstk tf test` passes all `iac/tests/localstack.tftest.hcl` assertions against LocalStack, and all container stack smoke tests pass (LocalStack, HAPI FHIR R4, PostgreSQL 16 with OMOP CDM v5.4 `cdm` & `results` schemas, Glue 5.0 container).
- [x] `./validate_code.sh` continues to pass (`ruff`, `pyright`, `bandit`, pinned `semgrep`, `pip-audit`, `pytest`) with zero regressions.
- [x] `notes/004-phase-2-deferred-hipaa-and-infra.md` clearly records all Phase 6-deferred HIPAA items and `validate_infra.sh` follow-ups.
- [x] `.github/workflows/ci.yml` and `.github/workflows/deploy-aws.yml` remain aligned with `iac/` variables (`allowed_account_ids`, `enable_aws_only_resources`), partial S3 backend config, and `validate_infra.sh`.
