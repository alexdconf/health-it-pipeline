# 002 — Phase 1 Critic Review & Remediations

*Date: 2026-11-25*  
*Context: Post-implementation review of Phase 1 (`implement_phase_one` worktree) covering Synthea v4.0.0 FHIR R4/CSV dual export, OHDSI WhiteRabbit v1.0.0 profiling, and code/script quality gates.*

Seven issues were identified across two review passes and remediated before closing Phase 1. They are documented here for traceability and as direct input to Phase 3 PySpark ETL implementation.

---

## 1. FHIR R4 `MedicationRequest` Code Resolution & Absent `dispenseRequest`

- **Files**: `docs/ohdsi/fhir_r4_crosswalk.md`, `docs/ohdsi/profiling_notes.md`
- **Finding**:
  - In `data/synthea/fhir/MedicationRequest.ndjson` (60,162 records), `43,348` records use inline `medicationCodeableConcept`, while **`16,814` (27.9%) use `medicationReference`** (`Medication/<uuid>`) pointing to `Medication.ndjson` (`$.code.coding[0]`). Relying solely on `medicationCodeableConcept` would drop RxNorm codes for 27.9% of prescriptions in Phase 3.
  - **`0` of `60,162`** `MedicationRequest` records contain `dispenseRequest` in Synthea v4.0.0 bulk FHIR output.
- **Remediation**:
  - Updated the crosswalk and profiling notes to specify resolving RxNorm codes via `$.medicationCodeableConcept.coding[0]` with fallback by joining `$.medicationReference.reference` -> `Medication.ndjson` (`$.code.coding[0]`).
  - Documented that `refills` is `NULL` and `drug_exposure_end_date` falls back to `$.authoredOn` when `dispenseRequest` is absent.

---

## 2. Absent `Patient.address[0].district` in Bulk FHIR

- **File**: `docs/ohdsi/fhir_r4_crosswalk.md`
- **Finding**: Synthea v4.0.0 bulk FHIR populates `$.address[0].district` in **`0` of `1,132`** `Patient` records (unlike `patients.csv`'s `COUNTY` column).
- **Remediation**: Added an explicit note under the `location` mapping clarifying that `location.county` will be `NULL` when ingesting from FHIR unless enriched externally (e.g., via a ZIP-to-county lookup) in Phase 3.

---

## 3. Fail-Closed, Pinned `semgrep` Enforcement in `validate_code.sh`

- **File**: `validate_code.sh`
- **Finding**: `validate_code.sh` previously skipped `semgrep` with a warning when it was not on `PATH`, weakening SAST enforcement. Adding `semgrep` directly into `[dependency-groups].dev` in `pyproject.toml` pulled in 56 transitive dependencies (`mcp==1.29.0`, `opentelemetry-api==1.37.0`, `wcmatch==8.5.2`) carrying 8 CVEs flagged by `pip-audit`.
- **Remediation**: Switched `validate_code.sh` to run `uvx --from "semgrep==1.187.0" semgrep --config p/python --error src/` unconditionally—enforcing fail-closed, reproducible SAST in an isolated `uv` tool environment without polluting `uv.lock` or `.venv`.

---

## 4. Fail-Closed SHA-256 Verification in `setup.sh`

- **File**: `setup.sh`
- **Finding**: `verify_sha256` contained a leftover `PENDING` bypass and returned `0` with a warning if neither `shasum` nor `sha256sum` was available.
- **Remediation**: Removed the `PENDING` bypass and updated `verify_sha256` to `exit 1` with an error message when no SHA-256 binary is present.

---

## 5. Delimiter-Safe Path Substitution in `scripts/run_whiterabbit.sh`

- **File**: `scripts/run_whiterabbit.sh`
- **Finding**: `sed "s|^WORKING_FOLDER[[:space:]]*=.*|WORKING_FOLDER = ${CSV_DIR}|"` would break if `CSV_DIR` contained `|` or `&`.
- **Remediation**: Replaced `sed` with a delimiter-safe `awk -v dir="$CSV_DIR"` rewrite and re-verified `./scripts/run_whiterabbit.sh`.

---

## 6. Active Test Coverage for `openpyxl` Dev Dependency

- **File**: `tests/test_synthea_output.py`
- **Finding**: `openpyxl>=3.1.5` was declared in `[dependency-groups].dev` without being imported by any code or test.
- **Remediation**: Added `test_whiterabbit_scan_report_contains_expected_sheets` using `openpyxl` to validate that `docs/ohdsi/ScanReport.xlsx` is readable and contains `Field Overview`, `Table Overview`, and all required Synthea CSV table sheets.

---

## Rabbit-in-a-Hat Deliverables

- `docs/ohdsi/synthea_to_omop_v54.json.gz` (1.2 MB) and `docs/ohdsi/etl_spec.docx` (9.5 KB) were subsequently completed via the OHDSI Rabbit-in-a-Hat GUI and saved in `docs/ohdsi/`. All Phase 1 checklist items in `.agents/skills/executor-agent/references/PLAN_PHASE_1.md` are now complete.

## Final Verification

All Phase 1 automated gates pass after remediation:
- `bash -n setup.sh scripts/generate_synthea.sh scripts/run_whiterabbit.sh validate_code.sh`
- `./setup.sh`
- `./scripts/run_whiterabbit.sh`
- `./validate_code.sh` (`ruff`, `pyright`, `bandit`, pinned `semgrep==1.187.0` [151 rules / 0 findings], `pip-audit` [0 vulnerabilities], and `pytest` [22/22 passed])
