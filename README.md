# health-it-pipeline

An end-to-end **HL7 FHIR R4 to OMOP CDM v5.4** clinical data pipeline built as a learning project using AWS managed services in production and a containerized local validation stack.

- **AWS Target Stack**: AWS HealthLake -> Amazon S3 -> AWS Glue (PySpark) -> Amazon Aurora PostgreSQL (OMOP CDM v5.4), orchestrated by AWS Step Functions & EventBridge and hardened with AWS Lake Formation, AWS KMS, and AWS CloudTrail.
- **Local Validation Stack**: LocalStack Community (S3, IAM, Step Functions, KMS/CloudTrail) + Docker Compose containers for HAPI FHIR (HealthLake stand-in), AWS Glue PySpark (`amazon/aws-glue-libs`), PostgreSQL 16 (Aurora stand-in), and OHDSI R analytics (DQD & Achilles).

---

## Planning & Execution Workflow

This project is developed incrementally across six planned phases documented under `.agents/skills/executor-agent/references/`:

- **Master Roadmap**: [PLAN.md](./.agents/skills/executor-agent/references/PLAN.md)
- **Completed Phase 1 Plan**: [PLAN_PHASE_1.md](./.agents/skills/executor-agent/references/PLAN_PHASE_1.md)

| Phase | Status | Focus |
| :--- | :--- | :--- |
| **Phase 1** | **Completed** | Environment preflight (`setup.sh`), Synthea dual export (FHIR R4 Bulk NDJSON + CSV), OHDSI WhiteRabbit profiling, and Rabbit-in-a-Hat OMOP CDM v5.4 mapping + FHIR R4 crosswalk |
| **Phase 2** | Upcoming | AWS Terraform IaC (`iac/`), LocalStack Community + `docker-compose.yaml` local validation stack, and infrastructure validation gates (`validate_infra.sh`) |
| **Phase 3** | Upcoming | HealthLake / HAPI FHIR ingestion & S3 export, PySpark FHIR R4 -> OMOP CDM v5.4 transformation (with OHDSI Athena vocabularies), and Aurora / PostgreSQL 16 loading |
| **Phase 4** | Upcoming | AWS Step Functions + EventBridge orchestration (`iac/` updates) with pre-export FHIR and post-load OMOP validation gates |
| **Phase 5** | Upcoming | OHDSI DataQualityDashboard (DQD) conformance/plausibility checks and Achilles population characterization |
| **Phase 6** | Upcoming | HIPAA compliance & governance hardening in Terraform (`iac/`): AWS KMS, AWS Lake Formation, and AWS CloudTrail |

---

## Phase 1: Synthetic Data & OHDSI Assessment

### Prerequisites
- **Java 17 LTS** (Eclipse Temurin recommended via SDKMAN; see `.sdkmanrc`)
- **`uv`** and **Python 3.14** (see `.python-version` and `pyproject.toml`)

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
- `scripts/` — Bash runners for Java-based tools (`generate_synthea.sh`, `run_whiterabbit.sh`)
- `docs/ohdsi/` — WhiteRabbit scan report, profiling notes, FHIR R4 crosswalk, and Rabbit-in-a-Hat mapping artifacts
- `src/` — Python & PySpark pipeline code (`health_it_pipeline`)
- `tests/` — Automated unit, data integrity, and integration tests (`pytest`)
- `iac/` — Terraform infrastructure definitions for AWS & LocalStack validation
- `data/` — Local synthetic data workspace (`data/synthea/` is gitignored)
- `tools/` — Downloaded, checksum-verified Java binaries (`synthea`, `WhiteRabbit`; gitignored)
- `notes/` — Running project journal / miscellaneous notes during execution
- `.agents/skills/` — `executor-agent` (with `references/PLAN*.md`) and `critic-agent` skill definitions
- `setup.sh` / `validate_code.sh` / `validate_infra.sh` — Environment preflight and automated code, security, and infrastructure validation gates
