# 004 — Phase 2 Deferred HIPAA Controls & Infrastructure Validation Follow-Ups

*Date: 2026-12-01*  
*Context: Phase 2 (`PLAN_PHASE_2.md`) implements baseline AWS security controls (S3 public-access blocks, S3 versioning, SSE-S3 AES256, least-privilege IAM, private Aurora subnets, `storage_encrypted = true`, Secrets Manager master password) while explicitly deferring full HIPAA compliance hardening (KMS CMKs, Lake Formation, CloudTrail, enhanced audit logging) to **Phase 6** and orchestration triggers to **Phase 4**.*

To keep `checkov` fail-closed in Phase 2 without introducing blanket suppressions, every deferred finding is annotated inline with a targeted `# checkov:skip=<CHECK_ID>` comment. This note tracks every suppression and the exact Phase 4/6 actions required to remove them.

---

## 1. Inventory of Inline `# checkov:skip` Annotations

| Check ID | Resource & File | Target Phase | Rationale & Remediation Plan |
| :--- | :--- | :--- | :--- |
| `CKV_AWS_145` | `aws_s3_bucket.this` & `aws_s3_bucket_server_side_encryption_configuration.this` (`iac/modules/storage/main.tf`) | **Phase 6** | Baseline uses SSE-S3 (`AES256`). Replace with Customer-Managed KMS Keys (`aws:kms`) with automatic annual key rotation. |
| `CKV_AWS_18` | `aws_s3_bucket.this` (`iac/modules/storage/main.tf`) | **Phase 6** | Enable S3 server access logging delivering to the dedicated, locked-down HIPAA audit bucket provisioned in Phase 6. |
| `CKV_AWS_144` | `aws_s3_bucket.this` (`iac/modules/storage/main.tf`) | **N/A (Design)** | Cross-region replication is intentionally out of scope for the single-region dev/validation pipeline; revisit only if multi-region DR is required. |
| `CKV2_AWS_62` | `aws_s3_bucket.this` (`iac/modules/storage/main.tf`) | **Phase 4** | S3 EventBridge / bucket event notifications will be wired when Step Functions + EventBridge orchestration is added in Phase 4. |
| `CKV2_AWS_11` | `aws_vpc.this` (`iac/modules/networking/main.tf`) | **Phase 6** | Enable VPC Flow Logs streaming to encrypted CloudWatch Logs / S3 audit trail. |
| `CKV_AWS_394` | `data.aws_availability_zones.available` (`iac/modules/networking/main.tf`) | **N/A (Bounded)** | Uses `data.aws_availability_zones` with `slice(..., 0, 2)` so subnet placement stays portable across AWS regions while preventing silent subnet expansion if AWS adds new AZs. |
| `CKV_AWS_382` | `aws_vpc_security_group_egress_rule.glue_https` (`iac/modules/networking/main.tf`) | **Phase 6** | Glue ENIs currently allow outbound TCP/443 to reach S3 and AWS APIs; in Phase 6, replace broad `0.0.0.0/0` egress with S3 Gateway + Interface VPC Endpoints. |
| `CKV2_AWS_5` | `aws_security_group.glue` & `aws_security_group.aurora` (`iac/modules/networking/main.tf`) | **N/A (Graph Limitation)** | Both SGs are attached cross-module (`glue` -> `module.glue[0].aws_glue_connection.aurora_omop`, `aurora` -> `module.aurora[0].aws_rds_cluster.omop`), but Checkov's graph check does not trace conditional `count` module outputs. |
| `CKV_AWS_124` | `aws_cloudformation_stack.healthlake_datastore` (`iac/modules/healthlake/main.tf`) | **Phase 6** | Attach an encrypted SNS notification topic for CloudFormation stack lifecycle alerts (and add HealthLake `SseConfiguration` KMS CMK binding). |
| `CKV_AWS_195` | `aws_glue_job.fhir_to_omop` (`iac/modules/glue/main.tf`) | **Phase 6** | Attach an `aws_glue_security_configuration` enforcing KMS CMK encryption for S3, CloudWatch Logs, and job bookmarks. |
| `CKV_AWS_327` | `aws_rds_cluster.omop` (`iac/modules/aurora/main.tf`) | **Phase 6** | Bind a dedicated Customer-Managed KMS Key (`kms_key_id`) to Aurora storage encryption. |
| `CKV_AWS_313` | `aws_rds_cluster.omop` (`iac/modules/aurora/main.tf`) | **Phase 6** | Bind a Customer-Managed KMS Key (`master_user_secret_kms_key_id`) for the Secrets Manager-managed Aurora master password. |
| `CKV_AWS_324` | `aws_rds_cluster.omop` (`iac/modules/aurora/main.tf`) | **Phase 6** | Cluster already exports `postgresql` logs to CloudWatch; add custom cluster parameter group enforcing `rds.force_ssl = 1` and `pgaudit` logging. |
| `CKV_AWS_139` | `aws_rds_cluster.omop` (`iac/modules/aurora/main.tf`) | **N/A (Cost Guardrail)** | `deletion_protection` is conditionally `true` for `prod` and `false` for ephemeral `dev`/`staging` to ensure `deploy-aws.yml` `destroy` runs cleanly and prevent idle AWS costs. |
| `CKV2_AWS_8` | `aws_rds_cluster.omop` (`iac/modules/aurora/main.tf`) | **Phase 6** | Configure AWS Backup vault with KMS encryption and retention policies for HIPAA backups. |
| `CKV2_AWS_27` | `aws_rds_cluster.omop` (`iac/modules/aurora/main.tf`) | **Phase 6** | Enforce Aurora PostgreSQL query/audit logging via a dedicated DB cluster parameter group. |
| `CKV_AWS_118` | `aws_rds_cluster_instance.omop_writer` (`iac/modules/aurora/main.tf`) | **Phase 6** | Provision an Enhanced Monitoring IAM role and set `monitoring_interval = 60` on Aurora instances. |
| `CKV_AWS_354` | `aws_rds_cluster_instance.omop_writer` (`iac/modules/aurora/main.tf`) | **Phase 6** | Bind a Customer-Managed KMS Key (`performance_insights_kms_key_id`) for Aurora Performance Insights. |

---

## 2. Follow-Up Updates Required in Phase 3, Phase 4 & Phase 6

### Phase 3 (PySpark ETL & Aurora Loading) — Completed
- [x] Added `aws_glue_connection.aurora_omop` (`connection_type = "NETWORK"`) in `iac/modules/glue/main.tf` linking `aws_glue_job.fhir_to_omop` to private subnet `module.networking[0].private_subnet_ids[0]` and `glue_security_group_id`, plus pipeline `default_arguments` (`--s3-input-path`, `--s3-vocab-path`, `--jdbc-url`, `--db-secret-arn`, `--extra-py-files`).
- [x] Exported `master_user_secret_arn` and `database_name` from `iac/modules/aurora/outputs.tf`.
- [x] Added scoped EC2 VPC/ENI permissions (with `aws:TagKeys = ["aws-glue-service-resource"]` on `CreateTags`/`DeleteTags`), `glue:GetConnection`, and conditional `secretsmanager:GetSecretValue` (scoped strictly to Aurora's managed master secret ARN) to `glue_etl_access` in `iac/modules/iam/main.tf`.

### Phase 4 (Orchestration)
- Add `iac/modules/orchestration/` (AWS Step Functions state machine + EventBridge rule + least-privilege execution role).
- Remove `CKV2_AWS_62` skip on S3 buckets once EventBridge notifications are wired.
- Extend `iac/tests/localstack.tftest.hcl` to validate Step Functions state machine creation against LocalStack.

### Phase 6 (HIPAA Compliance & Governance Hardening)
- Add `iac/modules/kms/`, `iac/modules/lakeformation/`, and `iac/modules/cloudtrail/` modules.
- Add S3 `aws:SecureTransport` deny bucket policies in `iac/modules/storage/`.
- Add `SseConfiguration` KMS CMK binding to `AWS::HealthLake::FHIRDatastore` in `iac/modules/healthlake/`.
- Add `aws_glue_security_configuration` in `iac/modules/glue/`.
- Add Aurora cluster parameter group (`rds.force_ssl = 1`, `pgaudit`), KMS CMK bindings, Enhanced Monitoring role, and AWS Backup plan in `iac/modules/aurora/`.
- Remove all Phase 6 `# checkov:skip` annotations listed in Section 1 above.
- Tighten `validate_infra.sh` in Phase 6 so Checkov fails on any unexpected skipped check (e.g., auditing remaining skip annotations against an explicit allowlist or asserting zero HIPAA-control skips).

---

## 3. Phase 2 Implementation Notes

- **CI-Only Remote S3 Backend**: `backend "s3" {}` was moved from `iac/versions.tf` to `.github/workflows/deploy-aws.yml` (injected as `iac/backend.tf` immediately before `terraform init -backend-config=...`). This lets local `terraform init` and `lstk tf test` use ephemeral local state cleanly without hitting `lstk`'s backend-initialization check during `terraform providers schema -json`.
- **Pinned AWS Glue 5.0 Image Digest**: Amazon ECR Public publishes Glue 5.0 under `public.ecr.aws/glue/aws-glue-libs:5` (rather than the Glue 4.0 `glue_libs_X.0.0_image_01` naming convention), pinned by immutable digest (`public.ecr.aws/glue/aws-glue-libs:5@sha256:a54bd25fb72c55a2f28d07656a3cda943a042f345cc25f4c2c170667be864f01`); verified Spark 3.5 + Java 17 inside the running container via `tests/test_infra_stack.py`.
- **HAPI FHIR Healthcheck**: `hapiproject/hapi:v8.0.0-tomcat` (Bitnami Tomcat base) omits `curl`, so `docker-compose.yaml` probes `GET /fhir/metadata` using Bash's built-in `/dev/tcp/127.0.0.1/8080`.
