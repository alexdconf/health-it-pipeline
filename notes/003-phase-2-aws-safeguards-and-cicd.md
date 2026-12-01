# 003 — Phase 2 Plan Decisions: AWS Account Safeguards & GitHub Actions CI/CD Separation

*Date: 2026-12-01*  
*Context: Pre-implementation review and update of `.agents/skills/executor-agent/references/PLAN_PHASE_2.md` before executing Phase 2.*

During review of the Phase 2 Terraform architecture, we established an explicit boundary: **developer workstations must never deploy to a live AWS account**. Live AWS deployments happen exclusively through **GitHub Actions CI/CD**, while local workstations and PR CI validate the full AWS configuration statically and run integration tests solely against LocalStack + Docker Compose.

---

## 1. Single-Root Separation & Zero-Provisioning Static Analysis

- `iac/` remains a **single Terraform root module** (`iac/main.tf` + `iac/modules/*`) rather than duplicating separate `aws/` and `local/` roots.
- `var.enable_aws_only_resources` defaults to **`true`**, while `iac/tests/localstack.tftest.hcl` overrides it to `false` so LocalStack tests only exercise supported services (`storage` S3 buckets and `iam` roles/policies; plus Step Functions in Phase 4).
- **Stage 1 static analysis** (`terraform fmt -check`, `terraform init -backend=false`, `terraform validate`, `tflint`, `checkov`) evaluates the full AWS stack (`enable_aws_only_resources = true`) completely offline—it **provisions nothing and makes zero AWS API calls**.
- **Stage 2 integration tests** (`lstk tf test`) provision only LocalStack-compatible resources against `localhost:4566` in ephemeral test state and tear them down automatically on completion.

---

## 2. Workstation Fail-Closed Safeguards

To ensure an accidental `terraform plan` or `terraform apply` from a developer laptop cannot touch a live AWS account:

1. **Provider Account Allowlist (`iac/providers.tf` + `iac/variables.tf`)**:
   - `provider "aws"` sets `allowed_account_ids = var.allowed_account_ids`.
   - `var.allowed_account_ids` defaults to `["000000000000"]` (LocalStack's fixed account ID).
   - If real AWS credentials happen to be active on a workstation, Terraform aborts immediately via `sts:GetCallerIdentity` before reading or creating any live resources.
2. **CI-Only Remote S3 Backend (`deploy-aws.yml`)**:
   - `iac/versions.tf` omits a `backend "s3" {}` block so local Stage 1 (`terraform init -backend=false`) and Stage 2 (`terraform init` + `lstk tf test`) use ephemeral local state without touching remote AWS state, while `.github/workflows/deploy-aws.yml` injects `iac/backend.tf` (`terraform { backend "s3" {} }`) and supplies `-backend-config=...` during live CI/CD deployments.
3. **Ambient Credential Scrubbing (`validate_infra.sh`)**:
   - Stage 2 verifies LocalStack is reachable at `http://localhost:4566/_localstack/health` and clears ambient developer AWS environment variables (`AWS_PROFILE`, `AWS_SESSION_TOKEN`, `AWS_SHARED_CREDENTIALS_FILE`, `AWS_CONFIG_FILE`) prior to invoking `lstk tf`.

---

## 3. GitHub Actions CI/CD Architecture

Two workflows were added under `.github/workflows/` to keep local-stack validation and live AWS deployment cleanly separated:

| Workflow | Trigger | AWS Credentials | Purpose |
| :--- | :--- | :--- | :--- |
| [ci.yml](../.github/workflows/ci.yml) | `push`, `pull_request` (`main`), `workflow_dispatch` | **None** (`permissions: contents: read`) | Runs `./validate_code.sh`, starts `docker-compose.yaml`, runs `./validate_infra.sh iac` (Stage 1 static + Stage 2 LocalStack/Compose smoke tests), and tears down containers. |
| [deploy-aws.yml](../.github/workflows/deploy-aws.yml) | `workflow_dispatch` (`environment`: `dev`/`staging`/`prod`, `action`: `plan`/`apply`/`destroy`) | **GitHub OIDC** (`id-token: write`) | Authenticates to AWS via OIDC, initializes remote S3 state (`use_lockfile=true`), passes `TF_VAR_allowed_account_ids='["<AWS_ACCOUNT_ID>"]'` and `TF_VAR_enable_aws_only_resources="true"`, and executes `plan`, `apply`, or `destroy`. |

### AWS-Side Enforcement & One-Time Setup

The hard security boundary lives in AWS IAM: workstations should not hold deploy permissions for target AWS accounts. Before running `deploy-aws.yml` for a live environment (`dev`, `staging`, or `prod`), configure:

1. **AWS IAM OIDC Provider & Deploy Role**: Trust `token.actions.githubusercontent.com` scoped strictly to `repo:<owner>/health-it-pipeline:environment:<env>`.
2. **Remote Terraform State S3 Bucket**: Dedicated encrypted, versioned S3 bucket for Terraform state (supports native S3 lockfiles via `use_lockfile=true` on Terraform >= 1.10).
3. **GitHub Environment Variables** (*Settings -> Environments -> `<env>`*):
   - `AWS_DEPLOY_ROLE_ARN` — ARN of the OIDC IAM role
   - `AWS_ACCOUNT_ID` — 12-digit target AWS account ID (injected into `TF_VAR_allowed_account_ids`)
   - `AWS_REGION` — target AWS region (e.g., `us-east-1`)
   - `TF_STATE_BUCKET` — S3 bucket name for Terraform remote state

---

## 4. Plan Renumbering Note

- Because this decision note occupies `notes/003-phase-2-aws-safeguards-and-cicd.md`, the Phase 2 execution note tracking Phase 6-deferred Checkov skips and `validate_infra.sh` follow-ups was updated in `PLAN_PHASE_2.md` to `notes/004-phase-2-deferred-hipaa-and-infra.md`.
