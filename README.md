# health-it-pipeline

An end-to-end **HL7 FHIR R4 to OMOP CDM v5.4** clinical data pipeline built as a learning project using AWS managed services in production and a containerized local validation stack.

- **AWS Target Stack**: AWS HealthLake -> Amazon S3 -> AWS Glue (PySpark) -> Amazon Aurora PostgreSQL (OMOP CDM v5.4), orchestrated by AWS Step Functions & EventBridge and hardened with AWS Lake Formation, AWS KMS, and AWS CloudTrail.
- **Local Validation Stack**: LocalStack Community (S3, IAM, Step Functions, KMS/CloudTrail) + Docker Compose containers for HAPI FHIR (HealthLake stand-in), AWS Glue PySpark (`amazon/aws-glue-libs`), PostgreSQL 16 (Aurora stand-in), and OHDSI R analytics (DQD & Achilles).

---

## Planning & Execution Workflow

This project is developed incrementally across six planned phases documented under `.agents/skills/executor-agent/references/`:

- **Master Roadmap**: [PLAN.md](./.agents/skills/executor-agent/references/PLAN.md)
- **Active Phase Plan**: [PLAN_PHASE_1.md](./.agents/skills/executor-agent/references/PLAN_PHASE_1.md)

| Phase | Focus |
| :--- | :--- |
| **Phase 1** | Environment preflight (`setup.sh`), Synthea dual export (FHIR R4 Bulk NDJSON + CSV), OHDSI WhiteRabbit profiling, and Rabbit-in-a-Hat OMOP CDM v5.4 mapping + FHIR R4 crosswalk |
| **Phase 2** | AWS Terraform IaC (`iac/`), LocalStack Community + `docker-compose.yaml` local validation stack, and infrastructure validation gates (`validate_infra.sh`) |
| **Phase 3** | HealthLake / HAPI FHIR ingestion & S3 export, PySpark FHIR R4 -> OMOP CDM v5.4 transformation (with OHDSI Athena vocabularies), and Aurora / PostgreSQL 16 loading |
| **Phase 4** | AWS Step Functions + EventBridge orchestration (`iac/` updates) with pre-export FHIR and post-load OMOP validation gates |
| **Phase 5** | OHDSI DataQualityDashboard (DQD) conformance/plausibility checks and Achilles population characterization |
| **Phase 6** | HIPAA compliance & governance hardening in Terraform (`iac/`): AWS KMS, AWS Lake Formation, and AWS CloudTrail |

### Agent-Assisted Execution & Review

Each phase follows a two-step **Executor -> Critic** workflow defined in `.agents/skills/`:

1. **Execution ([executor-agent](./.agents/skills/executor-agent/SKILL.md))**: Implements a single Phase strictly according to `PLAN.md` and `PLAN_PHASE_<N>.md`, running the appropriate quality gates (`./validate_code.sh`, `./validate_infra.sh`) for all code and infrastructure changes.
2. **Independent Critique ([critic-agent](./.agents/skills/critic-agent/SKILL.md))**: Runs in a fresh, isolated context with only the Phase number `<N>`—independently auditing the git diff, plan adherence, FHIR/OMOP data integrity, and security posture, and re-running validation gates directly.

---

## Repository Notes (`notes/`)

The `notes/` directory serves as an informal engineering journal (almost like a blog) for miscellaneous information captured during execution—design trade-offs, tool quirks, OHDSI/FHIR learnings, troubleshooting notes, and observations that don't belong in formal code or IaC documentation.

---

## Key Directories

- `src/` — Python & PySpark pipeline code (`health_it_pipeline`)
- `tests/` — Automated unit, data integrity, and integration tests (`pytest`)
- `iac/` — Terraform infrastructure definitions for AWS & LocalStack validation
- `data/` — Local synthetic data workspace (generated Synthea outputs are gitignored)
- `notes/` — Running project journal / miscellaneous notes during execution
- `.agents/skills/` — `executor-agent` (with `references/PLAN*.md`) and `critic-agent` skill definitions
- `validate_code.sh` / `validate_infra.sh` — Automated code, security, and infrastructure validation gates
