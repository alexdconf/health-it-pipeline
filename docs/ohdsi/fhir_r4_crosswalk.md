# Synthea CSV <-> OMOP CDM v5.4 <-> FHIR R4 Bulk NDJSON Crosswalk

This crosswalk links the **OHDSI Rabbit-in-a-Hat** source-to-OMOP CDM v5.4 mapping specification (designed from `docs/ohdsi/ScanReport.xlsx` over Synthea CSVs) directly to the **HL7 FHIR R4 Bulk NDJSON** resources exported by Synthea (`config/synthea/synthea.properties`, US Core IG enabled). Downstream Phase 3 AWS Glue PySpark jobs implement these exact JSONPath extractions and transformation rules.

---

## Global Transformation Conventions

1. **Deterministic Integer Surrogate Keys**:
   - OMOP CDM v5.4 primary/foreign keys (`person_id`, `visit_occurrence_id`, `provider_id`, `care_site_id`, `location_id`, event IDs) are 64-bit/32-bit integers, whereas FHIR R4 IDs are UUIDs.
   - Generate deterministic positive integer keys in PySpark via `xxhash64` / SHA-256 truncated to signed 63-bit (or sequential `row_number()` persisted in a key-mapping lookup table keyed by `(resourceType, id)` for strict 32-bit `INTEGER` compatibility in PostgreSQL OMOP DDL).
2. **FHIR Reference Resolution**:
   - **Direct reference**: `"Patient/<uuid>"` -> extract suffix after `/`.
   - **Identifier reference**: `"Practitioner?identifier=http://hl7.org/fhir/sid/us-npi|<npi>"` or `"Organization?identifier=https://github.com/synthetichealth/synthea|<uuid>"` -> extract value after `|` and join against the corresponding resource's `identifier[].value`.
3. **Vocabulary Mapping (`concept` + `concept_relationship`)**:
   - Map FHIR `coding[].system` URI -> OMOP `vocabulary_id` (`http://snomed.info/sct` -> `SNOMED`, `http://loinc.org` -> `LOINC`, `http://www.nlm.nih.gov/research/umls/rxnorm` -> `RxNorm`, `http://hl7.org/fhir/sid/cvx` -> `CVX`, `http://hl7.org/fhir/sid/icd-10` -> `ICD10`/`ICD10CM`, `http://www.ada.org/cdt` -> `CDT`, `http://unitsofmeasure.org` -> `UCUM`, `http://nucc.org/provider-taxonomy` -> `NUCC`).
   - Look up `source_concept_id` in `concept` (`vocabulary_id` + `concept_code`), then resolve to a standard concept (`standard_concept = 'S'`) via `concept_relationship` where `relationship_id = 'Maps to'`.
   - **Unmapped codes**: Set `*_concept_id = 0` and always preserve the raw source code in `*_source_value`.
   - **Domain Routing**: Route each clinical record to its standard concept's `domain_id` (e.g., `Observation` with `domain_id = 'Measurement'` -> `measurement`, `domain_id = 'Observation'` -> `observation`).
4. **File Globbing**:
   - Match `<ResourceType>*.ndjson` in S3/local storage because Synthea appends an epoch timestamp to `Location`, `Organization`, `Practitioner`, and `PractitionerRole` NDJSON filenames.

---

## 1. `patients.csv` -> `person`, `death`, `location` (`Patient.ndjson`)

### `person`
| Synthea CSV Column | OMOP CDM v5.4 Column | FHIR R4 JSONPath (`Patient.ndjson`) | Transformation / Notes |
| :--- | :--- | :--- | :--- |
| `Id` | `person_id` | `$.id` | Deterministic integer surrogate key |
| `Id` | `person_source_value` | `$.id` | Raw FHIR `Patient.id` UUID |
| `GENDER` | `gender_concept_id` | `$.gender` | `male` -> `8507`, `female` -> `8532`, else `0` |
| `GENDER` | `gender_source_value` | `$.gender` | Raw FHIR administrative gender |
| `BIRTHDATE` | `year_of_birth`, `month_of_birth`, `day_of_birth`, `birth_datetime` | `$.birthDate` | Parse ISO `YYYY-MM-DD` (midnight UTC for `birth_datetime`) |
| `RACE` | `race_concept_id` | `$.extension[?(@.url=='http://hl7.org/fhir/us/core/StructureDefinition/us-core-race')].extension[?(@.url=='ombCategory')].valueCoding.code` | Map OMB race code (`2106-3` White -> `8527`, `2054-5` Black -> `8516`, `2028-9` Asian -> `8515`, `1002-5` AI/AN -> `8657`, `2076-8` NHPI -> `8557`, else `0`) |
| `RACE` | `race_source_value` | `$.extension[?(@.url=='...us-core-race')].extension[?(@.url=='text')].valueString` | Raw race text |
| `ETHNICITY` | `ethnicity_concept_id` | `$.extension[?(@.url=='http://hl7.org/fhir/us/core/StructureDefinition/us-core-ethnicity')].extension[?(@.url=='ombCategory')].valueCoding.code` | `2135-2` Hispanic/Latino -> `38003563`, `2186-5` Not Hispanic -> `38003564`, else `0` |
| `ETHNICITY` | `ethnicity_source_value` | `$.extension[?(@.url=='...us-core-ethnicity')].extension[?(@.url=='text')].valueString` | Raw ethnicity text |
| `ADDRESS`..`ZIP` | `location_id` | `$.address[0]` | Foreign key to deduplicated `location` row |

### `death` (populated only when `$.deceasedDateTime` is present)
| Synthea CSV Column | OMOP CDM v5.4 Column | FHIR R4 JSONPath (`Patient.ndjson`) | Transformation / Notes |
| :--- | :--- | :--- | :--- |
| `Id` | `person_id` | `$.id` | FK to `person.person_id` |
| `DEATHDATE` | `death_date`, `death_datetime` | `$.deceasedDateTime` | Parse ISO timestamp -> date & datetime |
| *(Constant)* | `death_type_concept_id` | *(Constant)* | `32817` (EHR) |

### `location` (from `Patient.address[0]` and `Organization.address[0]`)
> **Synthea Bulk FHIR Note**: Synthea v4.0.0 bulk FHIR output populates `$.address[0].district` in `0/1,132` `Patient` records (unlike `patients.csv`'s `COUNTY` column). As a result, `location.county` will be `NULL` when ingesting from FHIR unless enriched externally (e.g., via a ZIP-to-county lookup) in Phase 3.

| Synthea CSV Column | OMOP CDM v5.4 Column | FHIR R4 JSONPath (`Patient` / `Organization`) | Transformation / Notes |
| :--- | :--- | :--- | :--- |
| `ADDRESS` | `address_1` | `$.address[0].line[0]` | Street address line 1 |
| `CITY` | `city` | `$.address[0].city` | City name |
| `STATE` | `state` | `$.address[0].state` | 2-letter US state abbreviation |
| `ZIP` | `zip` | `$.address[0].postalCode` | 5-digit ZIP (truncate to 9 chars max) |
| `COUNTY` | `county` | `$.address[0].district` *(absent in Synthea v4.0.0 FHIR)* | `NULL` from FHIR unless enriched via ZIP-to-county lookup |
| `LAT` / `LON` | `latitude` / `longitude` | `$.address[0].extension[?(@.url=='http://hl7.org/fhir/StructureDefinition/geolocation')].extension[?(@.url=='latitude'/'longitude')].valueDecimal` | Geolocation extension |

---

## 2. `encounters.csv` -> `visit_occurrence`, `visit_detail` (`Encounter.ndjson`)

| Synthea CSV Column | OMOP CDM v5.4 Column | FHIR R4 JSONPath (`Encounter.ndjson`) | Transformation / Notes |
| :--- | :--- | :--- | :--- |
| `Id` | `visit_occurrence_id` | `$.id` | Deterministic integer surrogate key |
| `PATIENT` | `person_id` | `$.subject.reference` | Strip `Patient/` -> `person_id` |
| `ENCOUNTERCLASS` | `visit_concept_id` | `$.class.code` | `AMB` -> `9202`, `IMP` -> `9201`, `EMER` -> `9203`, `VR` -> `5083`, `HH` -> `581476`, else `0` |
| `ENCOUNTERCLASS` / `CODE` | `visit_source_value` | `$.class.code` / `$.type[0].coding[0].code` | Preserve encounter class & SNOMED type code |
| `START` | `visit_start_date`, `visit_start_datetime` | `$.period.start` | Parse ISO-8601 timestamp |
| `STOP` | `visit_end_date`, `visit_end_datetime` | `$.period.end` | Parse ISO-8601 timestamp (fallback to `period.start` if absent) |
| *(Constant)* | `visit_type_concept_id` | *(Constant)* | `32817` (EHR) |
| `PROVIDER` | `provider_id` | `$.participant[0].individual.reference` | Resolve NPI identifier reference via `Practitioner` |
| `ORGANIZATION` | `care_site_id` | `$.serviceProvider.reference` | Resolve Synthea UUID identifier reference via `Organization` |

*(Note: `visit_detail` mirrors `visit_occurrence` 1:1 when sub-encounter room/service transfers are not modeled separately in Synthea.)*

---

## 3. `conditions.csv` -> `condition_occurrence` (`Condition.ndjson`)

| Synthea CSV Column | OMOP CDM v5.4 Column | FHIR R4 JSONPath (`Condition.ndjson`) | Transformation / Notes |
| :--- | :--- | :--- | :--- |
| *(Generated)* | `condition_occurrence_id` | `$.id` | Deterministic integer surrogate key |
| `PATIENT` | `person_id` | `$.subject.reference` | Strip `Patient/` -> `person_id` |
| `ENCOUNTER` | `visit_occurrence_id` | `$.encounter.reference` | Strip `Encounter/` -> `visit_occurrence_id` |
| `CODE` + `SYSTEM` | `condition_concept_id`, `condition_source_concept_id` | `$.code.coding[0].system` + `$.code.coding[0].code` | Lookup SNOMED / ICD-10 -> standard OMOP concept via `"Maps to"` |
| `CODE` | `condition_source_value` | `$.code.coding[0].code` | Raw code (SNOMED or ICD-10) |
| `START` | `condition_start_date`, `condition_start_datetime` | `$.onsetDateTime` (fallback `$.recordedDate`) | Parse ISO-8601 timestamp |
| `STOP` | `condition_end_date`, `condition_end_datetime` | `$.abatementDateTime` | Nullable (active/chronic conditions have no abatement date) |
| *(Constant)* | `condition_type_concept_id` | *(Constant)* | `32817` (EHR) |

---

## 4. `observations.csv` -> `measurement`, `observation` (`Observation.ndjson`)

> **Multi-component Handling**: When `$.component` is present and non-empty (e.g., Blood Pressure panel `85354-9`), explode `$.component[*]` into individual rows using `component.code.coding[0]` and `component.valueQuantity` while inheriting `subject`, `encounter`, and `effectiveDateTime`.
> **Domain Routing**: Route numeric/lab/vital concepts whose standard OMOP `domain_id = 'Measurement'` to `measurement`; route survey, social history, and `domain_id = 'Observation'` records to `observation`.

| Synthea CSV Column | OMOP CDM v5.4 Column | FHIR R4 JSONPath (`Observation.ndjson`) | Transformation / Notes |
| :--- | :--- | :--- | :--- |
| *(Generated)* | `measurement_id` / `observation_id` | `$.id` (+ component index) | Deterministic integer surrogate key |
| `PATIENT` | `person_id` | `$.subject.reference` | Strip `Patient/` -> `person_id` |
| `ENCOUNTER` | `visit_occurrence_id` | `$.encounter.reference` | Nullable (`3.57%` of observations have no encounter) |
| `CODE` | `measurement_concept_id` / `observation_concept_id` | `$.code.coding[0].system` + `.code` (or `$.component[*].code.coding[0]`) | LOINC / SNOMED -> standard concept via `"Maps to"` |
| `CODE` | `measurement_source_value` / `observation_source_value` | `$.code.coding[0].code` | Raw LOINC/SNOMED code |
| `DATE` | `measurement_date`, `measurement_datetime` / `observation_date`, `observation_datetime` | `$.effectiveDateTime` (fallback `$.issued`) | Parse ISO-8601 timestamp |
| `VALUE` (numeric) | `value_as_number` | `$.valueQuantity.value` (or `$.component[*].valueQuantity.value`) | Numeric float value |
| `VALUE` (text/coded) | `value_as_string`, `value_as_concept_id` | `$.valueCodeableConcept.coding[0]` / `$.valueString` | Map coded answer to standard concept when available |
| `UNITS` | `unit_concept_id`, `unit_source_value` | `$.valueQuantity.code` (`http://unitsofmeasure.org`) & `.unit` | Map UCUM code -> OMOP `UCUM` concept |
| *(Constant)* | `measurement_type_concept_id` / `observation_type_concept_id` | *(Constant)* | `32817` (EHR) |

---

## 5. `medications.csv` & `immunizations.csv` -> `drug_exposure` (`MedicationRequest.ndjson`, `Medication.ndjson`, `MedicationAdministration.ndjson`, `Immunization.ndjson`)

> **Synthea Bulk FHIR Notes**:
> - In `MedicationRequest.ndjson` (60,162 records), `43,348` records carry an inline `medicationCodeableConcept`, while **`16,814` (27.9%) use `medicationReference`** (`Medication/<uuid>`) pointing to `Medication.ndjson` (`$.code.coding[0]`). Phase 3 PySpark ETL must resolve both forms so 27.9% of prescriptions are not dropped.
> - `0` of `60,162` `MedicationRequest` records contain `dispenseRequest` in Synthea v4.0.0 bulk FHIR output; therefore `refills` is `NULL` and `drug_exposure_end_date` falls back to `$.authoredOn` (unless derived from another present field).

| Synthea CSV Column | OMOP CDM v5.4 Column | FHIR R4 JSONPath | Transformation / Notes |
| :--- | :--- | :--- | :--- |
| *(Generated)* | `drug_exposure_id` | `$.id` | Deterministic integer surrogate key |
| `PATIENT` | `person_id` | `MedicationRequest`/`MedicationAdministration`: `$.subject.reference`<br>`Immunization`: `$.patient.reference` | Strip `Patient/` -> `person_id` |
| `ENCOUNTER` | `visit_occurrence_id` | `MedicationRequest`/`Immunization`: `$.encounter.reference`<br>`MedicationAdministration`: `$.context.reference` | Strip `Encounter/` -> `visit_occurrence_id` |
| `CODE` | `drug_concept_id`, `drug_source_concept_id` | `MedicationRequest`: `$.medicationCodeableConcept.coding[0]` with fallback via `$.medicationReference.reference` -> `Medication.ndjson` `$.code.coding[0]` (RxNorm)<br>`MedicationAdministration`: `$.medicationCodeableConcept.coding[0]` (RxNorm)<br>`Immunization`: `$.vaccineCode.coding[0]` (CVX) | Map RxNorm / CVX -> standard OMOP Drug concept via `"Maps to"` |
| `CODE` | `drug_source_value` | Same `.code` as above | Raw RxNorm or CVX code |
| `START` / `DATE` | `drug_exposure_start_date`, `drug_exposure_start_datetime` | `MedicationRequest`: `$.authoredOn`<br>`MedicationAdministration`: `$.effectiveDateTime`<br>`Immunization`: `$.occurrenceDateTime` | Parse ISO-8601 timestamp |
| `STOP` | `drug_exposure_end_date`, `drug_exposure_end_datetime` | `MedicationRequest`: `$.authoredOn` (`dispenseRequest` is absent in Synthea v4.0.0 bulk FHIR)<br>`MedicationAdministration`: `$.effectiveDateTime`<br>`Immunization`: `$.occurrenceDateTime` | `NOT NULL` in OMOP CDM v5.4; falls back to start date when no end date is present |
| `DISPENSES` | `refills` | `NULL` (`dispenseRequest` is absent in `0/60,162` Synthea v4.0.0 `MedicationRequest` records) | Nullable integer |
| *(Constant)* | `drug_type_concept_id` | *(Constant)* | `32838` (EHR prescription) for `MedicationRequest`; `32818` (EHR administration) for `MedicationAdministration` & `Immunization` |

---

## 6. `procedures.csv` -> `procedure_occurrence` (`Procedure.ndjson`)

| Synthea CSV Column | OMOP CDM v5.4 Column | FHIR R4 JSONPath (`Procedure.ndjson`) | Transformation / Notes |
| :--- | :--- | :--- | :--- |
| *(Generated)* | `procedure_occurrence_id` | `$.id` | Deterministic integer surrogate key |
| `PATIENT` | `person_id` | `$.subject.reference` | Strip `Patient/` -> `person_id` |
| `ENCOUNTER` | `visit_occurrence_id` | `$.encounter.reference` | Strip `Encounter/` -> `visit_occurrence_id` |
| `CODE` + `SYSTEM` | `procedure_concept_id`, `procedure_source_concept_id` | `$.code.coding[0].system` + `$.code.coding[0].code` | Map SNOMED (`http://snomed.info/sct`) and CDT (`http://www.ada.org/cdt`) -> standard OMOP concept |
| `CODE` | `procedure_source_value` | `$.code.coding[0].code` | Raw SNOMED or CDT code |
| `START` | `procedure_date`, `procedure_datetime` | `$.performedPeriod.start` (fallback `$.performedDateTime`) | Parse ISO-8601 timestamp |
| `STOP` | `procedure_end_date`, `procedure_end_datetime` | `$.performedPeriod.end` | OMOP CDM v5.4 supports `procedure_end_date` |
| *(Constant)* | `procedure_type_concept_id` | *(Constant)* | `32817` (EHR) |

---

## 7. `allergies.csv` -> `observation` (`AllergyIntolerance.ndjson`)

| Synthea CSV Column | OMOP CDM v5.4 Column | FHIR R4 JSONPath (`AllergyIntolerance.ndjson`) | Transformation / Notes |
| :--- | :--- | :--- | :--- |
| *(Generated)* | `observation_id` | `$.id` | Deterministic integer surrogate key |
| `PATIENT` | `person_id` | `$.patient.reference` | Strip `Patient/` -> `person_id` |
| `ENCOUNTER` | `visit_occurrence_id` | `$.encounter.reference` (if present; nullable) | Often absent in US Core `AllergyIntolerance` |
| `CODE` + `SYSTEM` | `observation_concept_id`, `observation_source_concept_id` | `$.code.coding[0].system` + `$.code.coding[0].code` | Map SNOMED / RxNorm -> standard OMOP concept |
| `CODE` | `observation_source_value` | `$.code.coding[0].code` | Raw SNOMED or RxNorm code |
| `START` | `observation_date`, `observation_datetime` | `$.recordedDate` (fallback `$.onsetDateTime`) | Parse ISO-8601 timestamp |
| *(Constant)* | `observation_type_concept_id` | *(Constant)* | `32817` (EHR) |

---

## 8. `providers.csv` -> `provider` (`Practitioner.*.ndjson` + `PractitionerRole.*.ndjson`)

| Synthea CSV Column | OMOP CDM v5.4 Column | FHIR R4 JSONPath | Transformation / Notes |
| :--- | :--- | :--- | :--- |
| `Id` | `provider_id` | `Practitioner: $.id` | Deterministic integer surrogate key |
| `NAME` | `provider_name` | `Practitioner: $.name[0].prefix[0] + given[0] + family` | Formatted provider name |
| *(NPI)* | `npi` | `Practitioner: $.identifier[?(@.system=='http://hl7.org/fhir/sid/us-npi')].value` | 10-digit NPI (join key to `PractitionerRole`) |
| `GENDER` | `gender_concept_id`, `gender_source_value` | `Practitioner: $.gender` | `male` -> `8507`, `female` -> `8532`, else `0` |
| `SPECIALITY` | `specialty_concept_id`, `specialty_source_value` | `PractitionerRole: $.specialty[0].coding[0].code` (or `$.code[0].coding[0].code`) | Map NUCC taxonomy (`http://nucc.org/provider-taxonomy`) -> OMOP `NUCC` concept |
| `ORGANIZATION` | `care_site_id` | `PractitionerRole: $.organization.identifier.value` | Join to `Organization.id` -> `care_site_id` |

---

## 9. `organizations.csv` -> `care_site` (`Organization.*.ndjson`)

| Synthea CSV Column | OMOP CDM v5.4 Column | FHIR R4 JSONPath (`Organization.*.ndjson`) | Transformation / Notes |
| :--- | :--- | :--- | :--- |
| `Id` | `care_site_id` | `$.id` | Deterministic integer surrogate key |
| `NAME` | `care_site_name` | `$.name` | Organization display name |
| `Id` | `care_site_source_value` | `$.id` | Raw Organization UUID |
| `ADDRESS`..`ZIP` | `location_id` | `$.address[0]` | FK to deduplicated `location` row |

---

## 10. `payer_transitions.csv` -> `payer_plan_period` (`ExplanationOfBenefit.ndjson`)

> **Synthea Bulk FHIR Note**: Synthea does not export standalone `Coverage.ndjson`. Coverage records are embedded as contained resources (`$.contained[?(@.resourceType=='Coverage')]`) inside `ExplanationOfBenefit.ndjson`.

| Synthea CSV Column | OMOP CDM v5.4 Column | FHIR R4 JSONPath (`ExplanationOfBenefit.ndjson`) | Transformation / Notes |
| :--- | :--- | :--- | :--- |
| *(Generated)* | `payer_plan_period_id` | Derived per `(person_id, payer, contiguous period)` | Deterministic integer surrogate key |
| `PATIENT` | `person_id` | `$.patient.reference` | Strip `Patient/` -> `person_id` |
| `START_DATE` | `payer_plan_period_start_date` | `MIN($.billablePeriod.start)` per `(person, payer)` | Aggregate contiguous claim/EOB coverage spans |
| `END_DATE` | `payer_plan_period_end_date` | `MAX($.billablePeriod.end)` per `(person, payer)` | Aggregate contiguous claim/EOB coverage spans |
| `PAYER` | `payer_source_value`, `plan_source_value` | `$.contained[?(@.resourceType=='Coverage')].payor[0].display` (fallback `$.insurance[0].coverage.display`) | Payer/plan name |

---

## 11. *(Derived)* -> `observation_period`

| OMOP CDM v5.4 Column | Derivation Rule (FHIR R4 / OMOP) |
| :--- | :--- |
| `observation_period_id` | Deterministic integer surrogate key per `person_id` |
| `person_id` | Every `person_id` present in `person` |
| `observation_period_start_date` | `MIN(event_start_date)` across `visit_occurrence`, `condition_occurrence`, `measurement`, `observation`, `drug_exposure`, `procedure_occurrence` (clamped `>= birth_date`) |
| `observation_period_end_date` | `MAX(COALESCE(event_end_date, event_start_date))` across all clinical event tables (clamped `<= death_date` when deceased) |
| `period_type_concept_id` | `32817` (EHR) |
