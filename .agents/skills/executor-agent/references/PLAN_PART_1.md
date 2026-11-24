# Health IT Pipeline — Plan Part 1 (Phase I): Synthetic Data & OHDSI Assessment

> **Parent Index**: [PLAN.md](./PLAN.md)

## Objectives

1. Provide a reproducible local environment preflight (`setup.sh`) verifying both Python (`uv`) and Java 17 (Temurin) toolchains.
2. Deterministically generate synthetic clinical data with **Synthea** in both **FHIR R4 Bulk NDJSON** (for downstream HealthLake/Glue ingestion) and **native CSV** formats (for WhiteRabbit profiling).
3. Profile the synthetic source schema and value distributions using **OHDSI WhiteRabbit** to generate `ScanReport.xlsx`.
4. Author the **OMOP CDM v5.4** ETL mapping specification using **OHDSI Rabbit-in-a-Hat**, paired with an explicit **Synthea CSV <-> FHIR R4 Resource Crosswalk** so downstream Glue PySpark jobs map directly from FHIR R4 NDJSON resources.

---

## Target Repository Layout (Phase I)

```text
health-it-pipeline/
├── setup.sh                              # Root preflight: checks Python (uv) & Java 17 (Temurin) + tools/
├── .gitignore                            # Ignore data/synthea/ and tools/ binaries
├── config/
│   ├── synthea/
│   │   └── synthea.properties            # Reproducible Synthea configuration
│   └── whiterabbit/
│       └── WhiteRabbit.ini               # Headless WhiteRabbit CLI scan config
├── scripts/
│   ├── generate_synthea.sh               # Bash runner for Synthea (Java 17)
│   └── run_whiterabbit.sh                # Bash runner for WhiteRabbit CLI (Java 17)
├── tools/                                # [gitignored] Pinned Java binaries (Synthea JAR, WhiteRabbit)
├── data/
│   └── synthea/                          # [gitignored] Generated fhir/ (NDJSON) & csv/ outputs
├── docs/
│   └── ohdsi/
│       ├── ScanReport.xlsx               # WhiteRabbit profiling report
│       ├── synthea_to_omop_v54.json.gz   # Rabbit-in-a-Hat project file
│       ├── etl_spec.docx                 # Exported Rabbit-in-a-Hat ETL specification
│       ├── profiling_notes.md            # Data quality, null rates, and vocabulary findings
│       └── fhir_r4_crosswalk.md          # Mapping between Synthea CSVs and FHIR R4 NDJSON fields
└── tests/
    └── test_synthea_output.py            # Automated pytest validation of NDJSON & CSV outputs
```

> **Scripting Convention**: Prefer **Bash scripts** (`scripts/*.sh`, `setup.sh`) for invoking and orchestrating Java-based tools (Synthea, WhiteRabbit, Rabbit-in-a-Hat). Use **Python (`uv` + `pytest`)** for data validation tests and downstream ETL logic.

---

## Step 1.0: Environment Preflight (`setup.sh`)

Create an executable `setup.sh` at the repository root so any contributor can validate prerequisites before running Phase I.

**Tasks:**
- [ ] Verify **Java 17** (`java -version`) is installed and active on `PATH` (Eclipse Temurin 17 LTS recommended via SDKMAN; optionally include `.sdkmanrc` in the repo root). Fail fast with actionable SDKMAN install instructions if Java is missing or not major version 17.
- [ ] Verify **Python & `uv`** (`uv --version`, Python version matching `.python-version` / `pyproject.toml`) and run `uv sync` to ensure the virtual environment is ready.
- [ ] Verify (or download with pinned versions/checksums) required Java artifacts into `tools/`:
  - `tools/synthea-with-dependencies.jar`
  - `tools/WhiteRabbit/` (containing `bin/whiteRabbit` and `bin/rabbitInAHat`)
- [ ] Update `.gitignore` to exclude `data/synthea/` and `tools/` while keeping `config/`, `scripts/`, and `docs/ohdsi/` tracked in Git.

---

## Step 1.1: Reproducible Synthetic Data Generation with Synthea

Generate a deterministic synthetic patient cohort in both **FHIR R4 Bulk NDJSON** (matching AWS HealthLake's `StartFHIRImportJob` / `StartFHIRExportJob` format) and **Synthea CSV** format (for WhiteRabbit profiling).

**Tasks:**
- [ ] Create `config/synthea/synthea.properties` with explicit export settings:
  - `exporter.fhir.export = true`
  - `exporter.fhir.bulk_data = true`
  - `exporter.fhir.use_us_core_ig = true`
  - `exporter.csv.export = true`
  - `exporter.baseDirectory = ./data/synthea`
- [ ] Create `scripts/generate_synthea.sh` (`set -euo pipefail`) accepting optional overrides for population size (`POPULATION="${1:-1000}"`), seed (`SEED="${2:-42}"`), and state (`STATE="${3:-Massachusetts}"`):
  ```bash
  java -jar tools/synthea-with-dependencies.jar \
    -s "$SEED" \
    -p "$POPULATION" \
    -c config/synthea/synthea.properties \
    "$STATE"
  ```
  *(Use `-p 100` for quick smoke tests and `-p 1000` for WhiteRabbit profiling so value distributions and rare clinical tables are well-represented.)*
- [ ] Write automated validation tests in `tests/test_synthea_output.py` (executed via `uv run pytest`):
  - Confirm `data/synthea/fhir/` contains non-empty `.ndjson` files (including `Patient.ndjson`, `Encounter.ndjson`, `Condition.ndjson`, `Observation.ndjson`, `MedicationRequest.ndjson`, `Procedure.ndjson`, `Immunization.ndjson`).
  - Confirm `data/synthea/csv/` contains non-empty `.csv` files (`patients.csv`, `encounters.csv`, `conditions.csv`, `observations.csv`, `medications.csv`, `procedures.csv`, `immunizations.csv`, `allergies.csv`, `providers.csv`, `organizations.csv`, `payer_transitions.csv`).
  - Parse every line of sampled/all `.ndjson` files as valid JSON and assert presence of `resourceType` and `id`.
  - Assert that the patient count in `patients.csv` matches the line count in `Patient.ndjson`.

---

## Step 1.2: Source Data Profiling with OHDSI WhiteRabbit

Because WhiteRabbit profiles tabular/relational schemas rather than nested FHIR JSON, scan the Synthea native CSVs generated in Step 1.1 to inspect table structure, field types, null rates, and code distributions.

**Tasks:**
- [ ] Create `config/whiterabbit/WhiteRabbit.ini`:
  ```ini
  DATABASE_TYPE = Delimited File
  WORKING_FOLDER = ./data/synthea/csv
  SCAN_VALUES = true
  ROWS_PER_TABLE = 100000
  MIN_CELL_COUNT = 1
  MAX_DISTINCT_VALUES = 1000

  TABLE_TO_SCAN = patients.csv
  TABLE_TO_SCAN = encounters.csv
  TABLE_TO_SCAN = conditions.csv
  TABLE_TO_SCAN = observations.csv
  TABLE_TO_SCAN = medications.csv
  TABLE_TO_SCAN = procedures.csv
  TABLE_TO_SCAN = immunizations.csv
  TABLE_TO_SCAN = allergies.csv
  TABLE_TO_SCAN = careplans.csv
  TABLE_TO_SCAN = devices.csv
  TABLE_TO_SCAN = imaging_studies.csv
  TABLE_TO_SCAN = organizations.csv
  TABLE_TO_SCAN = providers.csv
  TABLE_TO_SCAN = payers.csv
  TABLE_TO_SCAN = payer_transitions.csv
  TABLE_TO_SCAN = supplies.csv
  ```
  *(Note: `MIN_CELL_COUNT = 1` is appropriate for purely synthetic, non-PHI Synthea data so low-frequency clinical codes are visible during ETL design; for real clinical data this must be `>= 5`.)*
- [ ] Create `scripts/run_whiterabbit.sh` (`set -euo pipefail`) to resolve absolute paths (if required by WhiteRabbit's `WORKING_FOLDER`), invoke `./tools/WhiteRabbit/bin/whiteRabbit -ini <resolved_ini>`, and copy the resulting `ScanReport.xlsx` to `docs/ohdsi/ScanReport.xlsx`.
- [ ] Review `docs/ohdsi/ScanReport.xlsx` and document key findings in `docs/ohdsi/profiling_notes.md`:
  - Row counts, null rates, and date ranges per table.
  - Coding systems observed (e.g., SNOMED-CT, LOINC, RxNorm, CVX, ICD-10-CM, NDC) — this directly defines the OHDSI Athena vocabulary bundle required in later phases.
  - Key anomalies or edge cases (e.g., missing stop dates on active conditions/medications, deceased patients, duplicate/unmapped codes, referential integrity across `PATIENT`, `ENCOUNTER`, `PROVIDER`, `ORGANIZATION`).

---

## Step 1.3: OMOP CDM v5.4 Mapping with Rabbit-in-a-Hat & FHIR R4 Crosswalk

Use OHDSI **Rabbit-in-a-Hat** to design the formal source-to-OMOP CDM v5.4 ETL specification, and maintain an explicit crosswalk to the FHIR R4 Bulk NDJSON resources so downstream Glue jobs remain traceable to the OHDSI design.

**Tasks:**
- [ ] Launch Rabbit-in-a-Hat (`./tools/WhiteRabbit/bin/rabbitInAHat`), open `docs/ohdsi/ScanReport.xlsx`, and select **OMOP CDM v5.4** as the target data model.
- [ ] Complete table-level and field-level mappings for the core OMOP CDM v5.4 domains:

| Synthea CSV Source | Target OMOP CDM v5.4 Table(s) | Corresponding FHIR R4 NDJSON Resource(s) |
| :--- | :--- | :--- |
| `patients.csv` | `person`, `death`, `location` | `Patient.ndjson` |
| `encounters.csv` | `visit_occurrence`, `visit_detail` | `Encounter.ndjson` |
| `conditions.csv` | `condition_occurrence` | `Condition.ndjson` |
| `observations.csv` | `measurement`, `observation` | `Observation.ndjson` |
| `medications.csv` | `drug_exposure` | `MedicationRequest.ndjson`, `MedicationAdministration.ndjson` |
| `procedures.csv` | `procedure_occurrence` | `Procedure.ndjson` |
| `immunizations.csv` | `drug_exposure` | `Immunization.ndjson` |
| `allergies.csv` | `observation` | `AllergyIntolerance.ndjson` |
| `providers.csv` | `provider` | `Practitioner.ndjson` |
| `organizations.csv` | `care_site` | `Organization.ndjson` |
| `payer_transitions.csv` | `payer_plan_period` | `Coverage.ndjson`, `ExplanationOfBenefit.ndjson` |
| *(Derived)* | `observation_period` | Min/max clinical event dates per `Patient.id` |

- [ ] Document ETL transformation rules inside Rabbit-in-a-Hat comments (e.g., UUID-to-integer surrogate key strategy for `person_id` / `visit_occurrence_id`, vocabulary concept lookups via `concept` + `concept_relationship` for `"Maps to"`, handling unmapped codes with `concept_id = 0` while preserving `*_source_value`).
- [ ] Save and commit Rabbit-in-a-Hat outputs:
  - `docs/ohdsi/synthea_to_omop_v54.json.gz` (editable project file)
  - `docs/ohdsi/etl_spec.docx` (generated ETL specification document)
- [ ] Author `docs/ohdsi/fhir_r4_crosswalk.md` documenting exact FHIR R4 JSONPath expressions for every mapped field in the Rabbit-in-a-Hat spec (e.g., `Condition.code.coding[0].system` + `.code`, `Condition.subject.reference`, `Condition.encounter.reference`, `Condition.onsetDateTime`, `Condition.abatementDateTime`).

---

## Phase I Exit Criteria & Verification Gates

Before transitioning to Part 2 (LocalStack/Docker infrastructure & HealthLake/HAPI FHIR ingestion), verify all items below:

- [ ] `./setup.sh` exits `0` cleanly on macOS with Java 17 (Temurin) and `uv`/Python configured.
- [ ] `./scripts/generate_synthea.sh` reproduces both `data/synthea/fhir/*.ndjson` and `data/synthea/csv/*.csv` deterministically.
- [ ] `uv run pytest tests/test_synthea_output.py` passes all NDJSON/CSV integrity assertions.
- [ ] `./scripts/run_whiterabbit.sh` generates `docs/ohdsi/ScanReport.xlsx` without errors.
- [ ] `docs/ohdsi/profiling_notes.md`, `docs/ohdsi/synthea_to_omop_v54.json.gz`, `docs/ohdsi/etl_spec.docx`, and `docs/ohdsi/fhir_r4_crosswalk.md` are complete and committed.
- [ ] **Code Quality Gate**: Review and update `validate_code.sh` (and `pyproject.toml` dev dependency groups) as needed so it executes cleanly via `uv run` and aligns with the repository's active Python stack (e.g., adjusting `semgrep` rules if FastAPI is not in use), then confirm `./validate_code.sh` passes.
