# 001 — Planning Gaps & Architectural Considerations

*Date: 2026-11-24*  
*Context: Early architectural review after drafting the 6-phase roadmap in `.agents/skills/executor-agent/references/PLAN.md`.*

These are five practical details intentionally captured here rather than over-specifying the high-level `PLAN.md` index. They should be revisited when authoring the detailed `PLAN_PHASE_<N>.md` documents for Phases 2–6.

---

## 1. OHDSI Athena Vocabulary Acquisition & Loading Strategy (Phase 2 / Phase 3)

Mapping FHIR R4 codes (SNOMED-CT, LOINC, RxNorm, CVX, ICD-10-CM) to standard OMOP CDM v5.4 `concept_id`s requires the **OHDSI Athena** vocabulary tables (`CONCEPT.csv`, `CONCEPT_RELATIONSHIP.csv`, `CONCEPT_ANCESTOR.csv`, `VOCABULARY.csv`, `DOMAIN.csv`, etc.).

- **Acquisition**: Requires a free account on `athena.ohdsi.org` and manual bundle download (SNOMED, LOINC, RxNorm, CVX, and ICD10CM are open; CPT4 requires a UMLS license if ever added).
- **Storage & Git Hygiene**: Keep downloaded Athena bundles in a gitignored directory (e.g., `data/athena/`) and load them into PostgreSQL 16 / Aurora (and optionally S3 Parquet for Glue PySpark joins).
- **Fast Unit Tests**: Maintain a tiny, checked-in fixture vocabulary subset under `tests/fixtures/` so `pytest` + local `SparkSession` unit tests can verify `"Maps to"` lookups and `concept_id = 0` fallbacks without needing multi-GB Athena files.

---

## 2. OMOP CDM v5.4 Schema Lifecycle (`cdm_source`, Constraints & Indexes) (Phase 2 / Phase 3 / Phase 5)

Standard OHDSI database practice separates schema setup into three stages:

1. **DDL First**: Create OMOP CDM v5.4 tables without heavy constraints/indexes before bulk loading.
2. **Bulk Load**: Load vocabulary tables and transformed clinical tables in referential order.
3. **Post-Load Constraints, Indexes & Metadata**:
   - Apply primary keys, foreign keys, and indexes after bulk loading for speed.
   - **Populate `cdm_source`**: Both **OHDSI DataQualityDashboard (DQD)** and **Achilles** (Phase 5) require a valid row in `cdm_source` (describing the CDM version `v5.4`, vocabulary version, and release dates) to execute cleanly.

---

## 3. Data-Level HIPAA De-Identification vs. AWS HealthLake Capabilities (Phase 3 / Phase 6)

Phase 6 covers *infrastructure* HIPAA controls (KMS, Lake Formation, CloudTrail), while *data-level* HIPAA de-identification has an important AWS HealthLake nuance:

- **What HealthLake does natively**: Integrates with **Amazon Comprehend Medical** to *detect and tag* clinical entities and PHI inside unstructured text (e.g., `DocumentReference` notes), storing annotations as FHIR extensions.
- **What HealthLake does NOT do natively**: HealthLake's bulk `$export` (`StartFHIRExportJob`) exports FHIR resources **as-is**—there is no single-click toggle to scrub or mask the 18 HIPAA Safe Harbor identifiers during export.
- **Pipeline design implication**: Data-level de-identification belongs in the **Glue / PySpark ETL layer** (Phase 3):
  - Drop direct structured identifiers (`Patient.name`, SSN, phone, street address) when mapping `Patient` -> OMOP `person`.
  - Decide whether `location` stores full ZIP vs. 3-digit ZIP (Safe Harbor) and whether dates are shifted.
  - Isolate any `person_id <-> FHIR Patient.id` surrogate-key crosswalk in a separate, restricted schema (governed via Lake Formation / IAM in Phase 6).
  - For unstructured clinical notes (if added later), invoke Comprehend Medical `DetectPHI` to redact text spans before landing curated data.

---

## 4. Load Pattern: Full-Refresh vs. Incremental (Phase 3 / Phase 4)

- **Recommendation for this learning project**: Start with an **idempotent Full-Refresh** pattern (staging or clean reload per run), which keeps Glue ETL and post-load reconciliation simple and deterministic.
- **Future extension**: Incremental loads can be layered later using FHIR `_lastUpdated` parameters on export + AWS Glue Job Bookmarks / upsert logic in PostgreSQL.

---

## 5. Testing Strategy & AWS Cost Guardrail (All Phases)

- **Incremental Testing**: Every Phase writes and passes its own tests (`pytest` + `./validate_code.sh` for Python/PySpark/data integrity; `*.tftest.hcl` + `./validate_infra.sh iac` for Terraform/LocalStack; DQD/Achilles in Phase 5).
- **Local-First Cost Guardrail**: Services like **AWS HealthLake**, **Amazon Aurora PostgreSQL**, and **NAT Gateways** incur meaningful hourly/monthly AWS charges if deployed via `terraform apply` and left running. Keep day-to-day development strictly local (`docker-compose.yaml` + LocalStack Community), and always pair any real AWS sandbox experiments with immediate `terraform destroy`.
