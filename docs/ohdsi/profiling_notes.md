# OHDSI WhiteRabbit Profiling Notes — Synthea Cohort (Phase 1)

## Cohort Generation Parameters

- **Generator**: Synthea `v4.0.0` (`tools/synthea-with-dependencies.jar`)
- **Command**: `./scripts/generate_synthea.sh 1000 42 Massachusetts`
- **Config**: `config/synthea/synthea.properties` (US Core IG enabled, FHIR R4 Bulk NDJSON + Native CSV dual export)
- **WhiteRabbit**: OHDSI WhiteRabbit `v1.0.0` (`config/whiterabbit/WhiteRabbit.ini`, `ROWS_PER_TABLE = 100000`, `MIN_CELL_COUNT = 1`, `MAX_DISTINCT_VALUES = 1000`)
- **Scan Report**: [`docs/ohdsi/ScanReport.xlsx`](./ScanReport.xlsx)
- **Cohort Size**: **1,132 total patients** (1,000 alive + 132 deceased)

> Note: `MIN_CELL_COUNT = 1` is used because Synthea data is 100% synthetic (non-PHI), allowing low-frequency clinical codes to be inspected during ETL design. For real clinical data, `MIN_CELL_COUNT` must be `>= 5`.

---

## Table Row Counts & Date Ranges

WhiteRabbit scanned all 16 configured Synthea CSV tables (capped at `100,000` rows per table for sampling). Exact full-file CSV row counts, FHIR R4 NDJSON equivalents, and date spans are summarized below:

| Synthea CSV Table | Full Row Count | WhiteRabbit Checked | Date Range (UTC / ISO) | Corresponding FHIR R4 NDJSON (Line Count) |
| :--- | ---: | ---: | :--- | :--- |
| `patients.csv` | 1,132 | 1,132 | Birth: `1916-01-14`..`2026-11-18`<br>Death: `1919-06-04`..`2026-07-18` | `Patient.ndjson` (1,132) |
| `encounters.csv` | 69,052 | 69,052 | `1916-01-15`..`2026-11-25` | `Encounter.ndjson` (69,052) |
| `conditions.csv` | 40,974 | 40,974 | `1916-01-14`..`2026-11-25` | `Condition.ndjson` (40,974) |
| `observations.csv` | 898,501 | 100,000 | `1916-01-15`..`2026-11-25` | `Observation.ndjson` (614,280)* |
| `medications.csv` | 60,162 | 60,162 | `1916-04-09`..`2026-11-25` | `MedicationRequest.ndjson` (60,162)<br>`MedicationAdministration.ndjson` (16,814) |
| `procedures.csv` | 152,336 | 100,000 | `1916-01-15`..`2026-11-25` | `Procedure.ndjson` (152,336) |
| `immunizations.csv` | 16,503 | 16,503 | `1945-05-29`..`2026-11-25` | `Immunization.ndjson` (16,503) |
| `allergies.csv` | 1,318 | 1,318 | `1920-08-26`..`2026-05-13` | `AllergyIntolerance.ndjson` (1,318) |
| `careplans.csv` | 3,799 | 3,799 | `1920-08-26`..`2026-11-19` | `CarePlan.ndjson` (3,799) |
| `devices.csv` | 1,812 | 1,812 | `1925-01-18`..`2026-11-08` | `Device.ndjson` (1,812) |
| `imaging_studies.csv` | 124,373 | 100,000 | `1953-02-08`..`2026-11-16` | `ImagingStudy.ndjson` (2,047)** |
| `organizations.csv` | 829 | 829 | N/A | `Organization.<ts>.ndjson` (829) |
| `providers.csv` | 829 | 829 | N/A | `Practitioner.<ts>.ndjson` (829)<br>`PractitionerRole.<ts>.ndjson` (829) |
| `payers.csv` | 10 | 10 | N/A | Contained in `ExplanationOfBenefit.ndjson` |
| `payer_transitions.csv` | 40,897 | 40,897 | `1969-01-05`..`2026-11-25` | `ExplanationOfBenefit.ndjson` (129,214) |
| `supplies.csv` | 9,524 | 9,524 | `1941-03-28`..`2026-11-24` | `SupplyDelivery.ndjson` (9,524) |

\* `observations.csv` has **898,501** rows vs. **614,280** resources in `Observation.ndjson` because multi-component FHIR Observations (e.g., blood pressure panels with systolic/diastolic `component[]`) are flattened into separate rows in CSV.
\*\* `imaging_studies.csv` emits one row per series/instance (`124,373` rows), whereas `ImagingStudy.ndjson` nests series/instances inside `2,047` study resources.

---

## Notable Null Rates (from `ScanReport.xlsx`)

| Table.Field | Empty Fraction | Clinical / ETL Interpretation |
| :--- | ---: | :--- |
| `patients.DEATHDATE` | 88.34% | 132 deceased patients (11.66%); populate OMOP `death` only when non-null. |
| `conditions.STOP` | 25.25% | 10,346 active/chronic conditions have no abatement date (`condition_end_date` is nullable in OMOP CDM v5.4). |
| `medications.STOP` | 4.87% | 2,929 ongoing prescriptions have no stop date; OMOP `drug_exposure_end_date` is `NOT NULL` in v5.4 — requires fallback (e.g., `start_date + days_supply` or `start_date`). |
| `allergies.STOP` | 100.00% | All 1,318 allergy records are active (`STOP` is completely empty); maps to `observation` where only `observation_date` is required. |
| `observations.ENCOUNTER` | 5.96% (3.57% full file) | 32,109 observations occur outside an encounter (`visit_occurrence_id` must remain nullable). |
| `observations.UNITS` | 28.86% | Qualitative/categorical observations (e.g., smoking status, survey answers) have no UCUM unit; route to `observation` or `value_as_concept_id` rather than numeric `measurement`. |
| `encounters.REASONCODE` | 42.81% | Optional admission/visit reason code. |
| `procedures.REASONCODE` | 71.05% | Optional procedure reason code. |
| `medications.REASONCODE` | 16.76% | Optional indication code. |
| `payer_transitions.SECONDARY_PAYER` | 90.28% | Most patients have primary coverage only. |
| `payers.ADDRESS/CITY/STATE/ZIP/PHONE` | 100.00% | Payer contact fields are unpopulated in Synthea CSVs. |

---

## Observed Coding Systems & Required OHDSI Athena Vocabularies

Inspecting both the CSV `SYSTEM` columns and FHIR R4 NDJSON `coding[].system` URIs defines the exact **OHDSI Athena vocabulary bundle** required in Phase 3:

| Coding System | FHIR R4 System URI | Where Observed | OMOP Vocabulary ID | Target OMOP Domain(s) |
| :--- | :--- | :--- | :--- | :--- |
| **SNOMED-CT** | `http://snomed.info/sct` | `Condition` (39,959), `Procedure` (141,099), `AllergyIntolerance` (1,198), `Encounter.type`, `Device`, `CarePlan`, `SupplyDelivery` | `SNOMED` | Condition, Procedure, Observation, Device |
| **ICD-10 / ICD-10-CM** | `http://hl7.org/fhir/sid/icd-10` | `Condition` (1,015) | `ICD10` / `ICD10CM` | Condition (map to standard SNOMED via `"Maps to"`) |
| **LOINC** | `http://loinc.org` | `Observation`, `DiagnosticReport`, `DocumentReference` | `LOINC` | Measurement, Observation |
| **RxNorm** | `http://www.nlm.nih.gov/research/umls/rxnorm` | `MedicationRequest`, `MedicationAdministration`, `Medication`, `AllergyIntolerance` (120) | `RxNorm` | Drug, Observation |
| **CVX** | `http://hl7.org/fhir/sid/cvx` | `Immunization` (16,503) | `CVX` | Drug (Vaccines -> `drug_exposure`) |
| **CDT (ADA Dental)** | `http://www.ada.org/cdt` | `Procedure` (11,237 dental procedures) | `CDT` | Procedure |
| **UCUM** | `http://unitsofmeasure.org` | `Observation.valueQuantity.code` | `UCUM` | Unit (`unit_concept_id`) |
| **NUCC Provider Taxonomy** | `http://nucc.org/provider-taxonomy` | `PractitionerRole.specialty` / `.code` | `NUCC` | Provider Specialty (`specialty_concept_id`) |
| **CDC Race & Ethnicity** | `urn:oid:2.16.840.1.113883.6.238` | `Patient` US Core race & ethnicity extensions | `Race` / `Ethnicity` | Person (`race_concept_id`, `ethnicity_concept_id`) |
| **HL7 v3-ActCode** | `http://terminology.hl7.org/CodeSystem/v3-ActCode` | `Encounter.class` (`AMB`, `IMP`, `EMER`, `VR`, `HH`, etc.) | `Visit` (manual crosswalk) | Visit (`visit_concept_id`) |

---

## Key Anomalies, Referential Integrity & ETL Design Edge Cases

1. **Referential Integrity (100% Clean in CSVs)**:
   - Zero orphaned `PATIENT` foreign keys across all clinical tables (`encounters`, `conditions`, `observations`, `medications`, `procedures`, `immunizations`, `allergies`, `payer_transitions`, `careplans`, `devices`, `imaging_studies`, `supplies`).
   - Zero orphaned `ENCOUNTER` foreign keys (though `observations.ENCOUNTER` is null in 32,109 rows).
   - Zero orphaned `PROVIDER` or `ORGANIZATION` foreign keys in `encounters.csv`.
2. **Encounter Class Distribution**:
   - `ambulatory` (37,329), `wellness` (13,655), `outpatient` (9,388), `urgentcare` (3,829), `emergency` (2,569), `inpatient` (1,390), `home` (296), `virtual` (284), `hospice` (160), `snf` (152).
   - Map `inpatient`/`snf`/`hospice` -> Inpatient (`9201`) or Long Term Care (`42898160`), `emergency` -> Emergency Room Visit (`9203`), `ambulatory`/`wellness`/`outpatient`/`urgentcare` -> Outpatient Visit (`9202`), `home` -> Home Visit (`581476`), `virtual` -> Telehealth (`5083`).
3. **FHIR R4 vs. CSV Structural Differences for Phase 3 PySpark ETL**:
   - **Multi-component Observations**: `Observation.ndjson` packs multi-component vitals (e.g., blood pressure) into `Observation.component[]`. PySpark ETL must explode `component[]` when present while preserving single-value `valueQuantity` / `valueCodeableConcept` / `valueString` observations.
   - **Timestamp-suffixed Infrastructure NDJSON Files**: Synthea exports `Location.<ts>.ndjson`, `Organization.<ts>.ndjson`, `Practitioner.<ts>.ndjson`, and `PractitionerRole.<ts>.ndjson` with a numeric epoch suffix. Phase 3 S3 readers must glob `<ResourceType>*.ndjson` rather than assuming `<ResourceType>.ndjson`.
   - **Provider Specialty & Organization Linkage**: `Practitioner` carries NPI (`http://hl7.org/fhir/sid/us-npi`) but not specialty or organization; join `Practitioner` with `PractitionerRole` on NPI to populate `provider.specialty_concept_id` and `provider.care_site_id`.
   - **Payer Coverage Representation**: Synthea bulk FHIR does not emit standalone `Coverage.ndjson`; coverage details appear as contained `Coverage` resources inside `ExplanationOfBenefit.ndjson` (`contained[?(@.resourceType=='Coverage')]`) with `billablePeriod` bounds.
   - **Reference Format Variations**: Clinical resources reference `Patient/<uuid>` and `Encounter/<uuid>`, whereas `location` and `serviceProvider` / `requester` references frequently use conditional identifier references (`Organization?identifier=https://github.com/synthetichealth/synthea|<uuid>` or `Practitioner?identifier=http://hl7.org/fhir/sid/us-npi|<npi>`). Phase 3 key resolution must parse both `ResourceType/<id>` and `ResourceType?identifier=<system>|<value>` forms.
   - **MedicationRequest Code Resolution & Absent `dispenseRequest`**: Of `60,162` `MedicationRequest` resources, `43,348` use inline `medicationCodeableConcept` while `16,814` (27.9%) use `medicationReference` (`Medication/<uuid>`) pointing to `Medication.ndjson` (`$.code.coding[0]`). Phase 3 PySpark ETL must join `Medication.ndjson` on `medicationReference` so these prescriptions retain their RxNorm codes. Additionally, `0` of `60,162` `MedicationRequest` records contain `dispenseRequest` in Synthea v4.0.0 bulk FHIR output, so `refills` is `NULL` and `drug_exposure_end_date` (which is `NOT NULL` in OMOP CDM v5.4) falls back to `authoredOn` unless derived from another present field.
