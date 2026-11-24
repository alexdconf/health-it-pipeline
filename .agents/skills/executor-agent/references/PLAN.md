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

    subgraph Future["Subsequent Parts (TBD)"]
        HL["AWS HealthLake<br/>(Local: HAPI FHIR)"]
        S3["Amazon S3<br/>(Local: LocalStack)"]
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
| **Part 2+** | *(TBD — `PLAN_PART_2.md`, ...)* | LocalStack/Docker infrastructure, HealthLake/HAPI FHIR ingestion, AWS Glue PySpark FHIR->OMOP ETL + Athena vocabularies, Aurora PostgreSQL loading & OHDSI DQD validation | *Not Yet Planned* |
