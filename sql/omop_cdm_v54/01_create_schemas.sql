-- OMOP CDM v5.4 Schema Bootstrap
-- Executed automatically on PostgreSQL 16 initialization (/docker-entrypoint-initdb.d/).
-- Creates:
--   - `cdm`:     OMOP CDM v5.4 clinical, health system, health economics, derived, and vocabulary tables.
--   - `results`: Reserved for Phase 5 OHDSI DataQualityDashboard (DQD) and Achilles outputs.

CREATE SCHEMA IF NOT EXISTS cdm;
CREATE SCHEMA IF NOT EXISTS results;
