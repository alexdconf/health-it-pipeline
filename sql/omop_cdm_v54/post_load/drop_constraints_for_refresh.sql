-- Idempotent pre-refresh teardown for OMOP CDM v5.4 full-refresh ETL runs.
-- Safely drops FK constraints, PK constraints, and secondary indexes in `cdm`
-- (if previously applied by `post_load/`), ensures `etl_crosswalk.person_id_map`
-- exists, and truncates clinical + crosswalk tables while preserving loaded
-- `cdm` vocabulary tables.

CREATE SCHEMA IF NOT EXISTS etl_crosswalk;

CREATE TABLE IF NOT EXISTS etl_crosswalk.person_id_map (
    person_id integer PRIMARY KEY,
    fhir_patient_id varchar(64) NOT NULL UNIQUE,
    loaded_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP
);

DO $$
DECLARE
    rec RECORD;
BEGIN
    -- 1. Drop all foreign-key constraints in `cdm`
    FOR rec IN
        SELECT conrelid::regclass AS table_name, conname
        FROM pg_constraint
        WHERE connamespace = 'cdm'::regnamespace
          AND contype = 'f'
    LOOP
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT IF EXISTS %I', rec.table_name, rec.conname);
    END LOOP;

    -- 2. Drop all primary-key constraints in `cdm`
    FOR rec IN
        SELECT conrelid::regclass AS table_name, conname
        FROM pg_constraint
        WHERE connamespace = 'cdm'::regnamespace
          AND contype = 'p'
    LOOP
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT IF EXISTS %I', rec.table_name, rec.conname);
    END LOOP;

    -- 3. Drop all secondary indexes in `cdm`
    FOR rec IN
        SELECT schemaname, indexname
        FROM pg_indexes
        WHERE schemaname = 'cdm'
    LOOP
        EXECUTE format('DROP INDEX IF EXISTS %I.%I', rec.schemaname, rec.indexname);
    END LOOP;
END
$$;

-- 4. Truncate clinical, health-system, health-economics, derived, and crosswalk tables
--    (leaves `cdm` vocabulary tables intact).
TRUNCATE TABLE
    cdm.payer_plan_period,
    cdm.observation,
    cdm.measurement,
    cdm.procedure_occurrence,
    cdm.drug_exposure,
    cdm.condition_occurrence,
    cdm.visit_detail,
    cdm.visit_occurrence,
    cdm.observation_period,
    cdm.death,
    etl_crosswalk.person_id_map,
    cdm.person,
    cdm.provider,
    cdm.care_site,
    cdm.location,
    cdm.cdm_source;
