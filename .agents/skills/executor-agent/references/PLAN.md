# Health IT Pipeline — Implementation Plan (Index)

## Project Overview & Target Architecture

Build an end-to-end **HL7 FHIR R4 to OMOP CDM v5.4** clinical data pipeline using AWS managed services in production and a lightweight containerized stack for local validation.

- **AWS Target Stack**: **AWS HealthLake** (FHIR R4 datastore & bulk NDJSON export) -> **Amazon S3** -> **AWS Glue (PySpark)** (FHIR R4 -> OMOP CDM v5.4 ETL + OHDSI Athena vocabularies) -> **Amazon Aurora PostgreSQL** (OMOP CDM v5.4 warehouse).
- **Local Validation Stack**: **LocalStack Community** (S3, IAM, Step Functions) + Docker containers for **HAPI FHIR** (HealthLake stand-in), **AWS Glue PySpark** (`amazon/aws-glue-libs`), and **PostgreSQL 16** (Aurora stand-in).

```mermaid
flowchart LR
    subgraph Part1["Part 1: Synthetic Data & OHDSI Assessment"]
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

    subgraph Part2["Part 2: Infrastructure & Local Validation (Terraform + Docker Compose)"]
        HL["AWS HealthLake<br/>(Local: HAPI FHIR)"]
        S3["Amazon S3 & IAM<br/>(Local: LocalStack Community)"]
        GLUE["AWS Glue PySpark<br/>(Local: Glue Container)"]
        AURORA["Amazon Aurora PostgreSQL<br/>OMOP CDM v5.4<br/>(Local: PostgreSQL 16)"]

        NDJSON -.-> HL -.-> S3 -.-> GLUE -.-> AURORA
        SPEC -.-> GLUE
    end
```

---

## Shared Conventions

- **Java Runtime**: Eclipse Temurin **Java 17 LTS** (via SDKMAN) for Synthea, OHDSI WhiteRabbit/Rabbit-in-a-Hat, and PySpark/Glue compatibility.
- **Python Runtime**: Managed via `uv` (`pyproject.toml` / `.python-version`).
- **Scripting Convention**: Prefer **Bash scripts** (`setup.sh`, `scripts/*.sh`) for invoking and orchestrating Java-based tools; use **Python (`uv` + `pytest`)** for data validation, tests, and ETL logic.
- **Git Hygiene**: Ignore large/reproducible artifacts (`data/synthea/`, `tools/`) while versioning configuration, scripts, IaC, and OHDSI design deliverables (`config/`, `scripts/`, `docs/ohdsi/`).

---

## Plan Parts

| Part | Document | Scope | Status |
| :--- | :--- | :--- | :--- |
| **Part 1 (Phase I)** | [PLAN_PART_1.md](./PLAN_PART_1.md) | Environment preflight (`setup.sh`), Synthea dual export (FHIR R4 Bulk NDJSON + CSV), OHDSI WhiteRabbit profiling, and Rabbit-in-a-Hat OMOP CDM v5.4 mapping + FHIR R4 crosswalk | **Planned (Current)** |
| **Part 2 (Phase II)** | *(Upcoming — `PLAN_PART_2.md`)* | AWS Terraform IaC (`iac/`), LocalStack Community + `docker-compose.yaml` local validation stack (HAPI FHIR, Glue PySpark, PostgreSQL 16), and infrastructure validation gates (`validate_infra.sh`) | **Outlined Below** |
| **Part 3+** | *(TBD — `PLAN_PART_3.md`, ...)* | HealthLake/HAPI FHIR ingestion, AWS Glue PySpark FHIR R4 -> OMOP CDM v5.4 ETL + Athena vocabularies, Aurora PostgreSQL loading, and OHDSI DataQualityDashboard / Achilles validation | *Not Yet Outlined* |

---

## Part 2 (Phase II) Outline: Infrastructure & Local Validation Stack

> *Detailed tasks will be broken out into `PLAN_PART_2.md` once Part 1 is complete.*

1. **AWS Infrastructure as Code (`iac/`) with Terraform**
   - Organize modular Terraform definitions for the AWS target stack:
     - **Storage & Security**: S3 buckets (raw FHIR NDJSON landing, HealthLake export, Glue scripts/staging), KMS encryption, and least-privilege IAM roles/policies.
     - **Clinical Store**: AWS HealthLake FHIR R4 datastore.
     - **Transform & Orchestration**: AWS Glue Data Catalog, PySpark ETL job definitions, and Step Functions / EventBridge orchestration.
     - **Target Warehouse**: Amazon Aurora PostgreSQL cluster configured for OMOP CDM v5.4.
   - Support clean environment targeting so LocalStack-supported resources (S3, IAM, Step Functions) can be deployed and tested locally while AWS-only/Pro services (HealthLake, Glue, Aurora) are validated statically via Terraform and emulated via Docker containers.

2. **Local Pipeline & Validation Stack (`docker-compose.yaml`)**
   - Define a single `docker-compose.yaml` at the repository root (plus `.dockerignore`) to run and validate the entire pipeline locally:
     - **LocalStack Community**: Emulates S3, IAM, and Step Functions for Terraform integration tests and local pipeline runs.
     - **HAPI FHIR (FHIR R4)**: Local stand-in for AWS HealthLake to ingest and serve Synthea FHIR R4 data.
     - **AWS Glue PySpark Container** (`amazon/aws-glue-libs`): Local Spark/Glue runtime wired to LocalStack S3 and local PostgreSQL.
     - **PostgreSQL 16**: Local stand-in for Amazon Aurora PostgreSQL, bootstrapped with OMOP CDM v5.4 DDL scripts.
   - Include container health checks and shared Docker networking so local end-to-end runs mirror AWS data flow.

3. **Infrastructure Validation Gates (`validate_infra.sh` & `setup.sh`)**
   - Extend `setup.sh` to check IaC/local-stack prerequisites (`docker`, `terraform`, `tflint`, `checkov`, LocalStack CLI/`lstk`).
   - Reconcile `validate_infra.sh` directory defaults (`iac/` vs. `infra/`) and verify both stages:
     - **Stage 1 (Static & Security Analysis)**: `terraform fmt -check`, `terraform validate`, `tflint`, and `checkov`.
     - **Stage 2 (LocalStack & Container Integration Tests)**: `*.tftest.hcl` executed against LocalStack (`lstk tf test`) plus `docker compose` stack smoke tests confirming HAPI FHIR, LocalStack, Glue container, and PostgreSQL 16 are healthy and reachable.
