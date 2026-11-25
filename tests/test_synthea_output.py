from __future__ import annotations

import csv
import json
from pathlib import Path

import openpyxl
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
SYNTHEA_DIR = REPO_ROOT / "data" / "synthea"
FHIR_DIR = SYNTHEA_DIR / "fhir"
CSV_DIR = SYNTHEA_DIR / "csv"
SCAN_REPORT_PATH = REPO_ROOT / "docs" / "ohdsi" / "ScanReport.xlsx"

REQUIRED_FHIR_RESOURCES = (
    "Patient",
    "Encounter",
    "Condition",
    "Observation",
    "MedicationRequest",
    "Procedure",
    "Immunization",
)

REQUIRED_CSV_FILES = (
    "patients.csv",
    "encounters.csv",
    "conditions.csv",
    "observations.csv",
    "medications.csv",
    "procedures.csv",
    "immunizations.csv",
    "allergies.csv",
    "providers.csv",
    "organizations.csv",
    "payer_transitions.csv",
)


def _fhir_files_for(resource_type: str) -> list[Path]:
    """Return NDJSON file(s) matching a FHIR resource type (direct or timestamp-suffixed)."""
    direct = FHIR_DIR / f"{resource_type}.ndjson"
    if direct.exists():
        return [direct]
    return sorted(FHIR_DIR.glob(f"{resource_type}.*.ndjson"))


def test_synthea_directories_exist() -> None:
    assert FHIR_DIR.is_dir(), f"Missing FHIR export directory: {FHIR_DIR}"
    assert CSV_DIR.is_dir(), f"Missing CSV export directory: {CSV_DIR}"


@pytest.mark.parametrize("resource_type", REQUIRED_FHIR_RESOURCES)
def test_required_fhir_ndjson_files_exist_and_non_empty(resource_type: str) -> None:
    files = _fhir_files_for(resource_type)
    assert files, f"Expected non-empty NDJSON export for {resource_type} in {FHIR_DIR}"
    total_size = sum(path.stat().st_size for path in files)
    assert total_size > 0, f"NDJSON export for {resource_type} is empty"


@pytest.mark.parametrize("csv_name", REQUIRED_CSV_FILES)
def test_required_csv_files_exist_and_non_empty(csv_name: str) -> None:
    csv_path = CSV_DIR / csv_name
    assert csv_path.is_file(), f"Missing expected CSV file: {csv_path}"
    assert csv_path.stat().st_size > 0, f"CSV file is empty: {csv_path}"

    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader, None)
        first_row = next(reader, None)
    assert header is not None and len(header) > 0, f"Missing header in {csv_path}"
    assert first_row is not None, f"CSV file has header only (no data rows): {csv_path}"


def test_ndjson_lines_are_valid_fhir_resources() -> None:
    ndjson_files = sorted(FHIR_DIR.glob("*.ndjson"))
    assert ndjson_files, f"No .ndjson files found in {FHIR_DIR}"

    for ndjson_path in ndjson_files:
        with ndjson_path.open("r", encoding="utf-8") as handle:
            line_count = 0
            for line_num, raw_line in enumerate(handle, start=1):
                line = raw_line.strip()
                if not line:
                    continue
                line_count += 1
                record = json.loads(line)
                assert isinstance(record, dict), (
                    f"{ndjson_path.name}:{line_num} did not parse to a JSON object"
                )
                assert isinstance(record.get("resourceType"), str) and record["resourceType"], (
                    f"{ndjson_path.name}:{line_num} missing non-empty 'resourceType'"
                )
                assert isinstance(record.get("id"), str) and record["id"], (
                    f"{ndjson_path.name}:{line_num} missing non-empty 'id'"
                )
            assert line_count > 0, f"NDJSON file has no JSON records: {ndjson_path.name}"


def test_patient_count_matches_between_csv_and_fhir_ndjson() -> None:
    patients_csv = CSV_DIR / "patients.csv"
    with patients_csv.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        csv_patient_count = sum(1 for _ in reader)

    patient_ndjson_files = _fhir_files_for("Patient")
    assert patient_ndjson_files, "No Patient NDJSON file(s) found"

    fhir_patient_count = 0
    for path in patient_ndjson_files:
        with path.open("r", encoding="utf-8") as handle:
            fhir_patient_count += sum(1 for line in handle if line.strip())

    assert csv_patient_count > 0, "Expected at least one patient in patients.csv"
    assert csv_patient_count == fhir_patient_count, (
        f"Patient count mismatch: patients.csv has {csv_patient_count}, "
        f"Patient NDJSON has {fhir_patient_count}"
    )


def test_whiterabbit_scan_report_contains_expected_sheets() -> None:
    assert SCAN_REPORT_PATH.is_file(), f"Missing WhiteRabbit ScanReport: {SCAN_REPORT_PATH}"
    wb = openpyxl.load_workbook(SCAN_REPORT_PATH, read_only=True, data_only=True)
    try:
        sheets = set(wb.sheetnames)
    finally:
        wb.close()

    expected_sheets = {"Field Overview", "Table Overview", *REQUIRED_CSV_FILES}
    missing = sorted(expected_sheets - sheets)
    assert not missing, f"ScanReport.xlsx is missing expected sheets: {missing}"
