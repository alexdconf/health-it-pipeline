-- OMOP CDM v5.4 Schema Bootstrap
-- Executed automatically on PostgreSQL 16 initialization (/docker-entrypoint-initdb.d/).
-- Creates:
--   - `cdm`:           OMOP CDM v5.4 clinical, health system, health economics, derived, and vocabulary tables.
--   - `results`:       Reserved for Phase 5 OHDSI DataQualityDashboard (DQD) and Achilles outputs.
--   - `etl_crosswalk`: Isolated HIPAA Safe Harbor crosswalk mapping OMOP `person_id` to FHIR `Patient.id`.

CREATE SCHEMA IF NOT EXISTS cdm;
CREATE SCHEMA IF NOT EXISTS results;
CREATE SCHEMA IF NOT EXISTS etl_crosswalk;

CREATE TABLE IF NOT EXISTS etl_crosswalk.person_id_map (
    person_id integer PRIMARY KEY,
    fhir_patient_id varchar(64) NOT NULL UNIQUE,
    loaded_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP
);
