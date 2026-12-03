# OHDSI Athena Vocabularies — Download & Local Placement Guide

OMOP CDM v5.4 relies on standardized OHDSI vocabularies (SNOMED-CT, LOINC, RxNorm, CVX, ICD-10-CM, UCUM, NUCC) to map source HL7 FHIR R4 codes to standard `concept_id`s via `"Maps to"` relationships and route observations to the proper OMOP clinical domain (`Measurement` vs. `Observation`).

Because OHDSI Athena vocabulary bundles are multi-gigabyte and subject to UMLS/vocabulary license terms, they are **not committed to Git** (`data/athena/` is listed in `.gitignore`).

---

## Option A: Full OHDSI Athena Vocabulary Bundle (Recommended for Full-Cohort Runs)

### 1. Register / Sign In at OHDSI Athena
1. Visit [https://athena.ohdsi.org/](https://athena.ohdsi.org/) and register for a free account (or sign in).

### 2. Select Required Vocabularies
Navigate to **Download** and select the vocabularies observed in [`docs/ohdsi/profiling_notes.md`](./profiling_notes.md):

- **Default OMOP Core Vocabularies** *(keep all pre-selected defaults checked)*:
  - `Domain`, `Vocabulary`, `Concept Class`, `Relationship`, `OMOP Extension`, `Type Concept`, `Gender`, `Race`, `Ethnicity`, `Visit`, `UCUM`
- **Additional Clinical Vocabularies** *(check each of these)*:
  - **`SNOMED`** (Conditions, Procedures, Observations, Allergies)
  - **`LOINC`** (Observations & Measurements)
  - **`RxNorm`** (MedicationRequest & MedicationAdministration)
  - **`CVX`** (Immunizations)
  - **`ICD10CM`** and **`ICD10`** (Diagnosis codes)
  - **`NUCC`** (PractitionerRole provider taxonomy / specialties)

> **License Note (`CDT` / `CPT4`)**: `CDT` (dental procedures) and `CPT4` require separate ADA/UMLS license approvals on Athena. If you do not enable `CDT`, Synthea dental procedure codes gracefully fall back to `procedure_concept_id = 0` with the raw code preserved in `procedure_source_value`.

### 3. Download & Extract into `data/athena/`
1. Click **Download Vocabularies**, name your bundle, and wait for the email notification.
2. Download the `.zip` archive and extract it directly into the gitignored `data/athena/` directory at the repository root:

```bash
mkdir -p data/athena
unzip /path/to/vocabulary_download_v5_*.zip -d data/athena
```

3. Verify the extracted files sit directly inside `data/athena/`:
   - `data/athena/CONCEPT.csv`
   - `data/athena/CONCEPT_RELATIONSHIP.csv`
   - `data/athena/CONCEPT_ANCESTOR.csv`
   - `data/athena/VOCABULARY.csv`
   - `data/athena/DOMAIN.csv`
   - `data/athena/CONCEPT_CLASS.csv`
   - `data/athena/RELATIONSHIP.csv`
   - `data/athena/CONCEPT_SYNONYM.csv`
   - `data/athena/DRUG_STRENGTH.csv`

### 4. Load into PostgreSQL & Stage S3 Parquet Lookups
With the local Docker Compose stack running (`docker compose up -d --wait`):

```bash
./scripts/load_athena_vocab.sh
```

This script:
1. Loads the tab-delimited Athena CSVs into PostgreSQL `cdm.*` vocabulary tables using `COPY`.
2. Extracts the loaded `vocabulary_version` from `VOCABULARY.csv` (`vocabulary_id = 'None'`).
3. Writes compact Parquet lookup tables (`concept` and filtered `"Maps to"` `concept_relationship`) to LocalStack S3 (`s3://<glue-assets-bucket>/vocab/`) so PySpark ETL jobs perform fast joins without re-parsing multi-GB TSVs.

---

## Option B: Compact Checked-In Test Fixture (CI & Quick Local Validation)

For unit tests, CI, and quick local end-to-end validation without downloading the full multi-GB Athena bundle, use the checked-in fixture under `tests/fixtures/athena/`:

```bash
./scripts/load_athena_vocab.sh --use-fixtures
```

The fixture includes `concept_id = 0`, all hardcoded OMOP standard concepts (gender, race, ethnicity, visit, type concepts, CDM v5.4 version concept `756265`), and representative `"Maps to"` rows across `SNOMED`, `ICD10CM`, `LOINC` (`Measurement` and `Observation` domains), `RxNorm`, `CVX`, `CDT`, `UCUM`, and `NUCC` so all OMOP CDM v5.4 foreign key constraints pass cleanly.
