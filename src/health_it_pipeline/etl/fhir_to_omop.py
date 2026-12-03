"""Unified AWS Glue 5.0 / local spark-submit entrypoint for FHIR R4 -> OMOP CDM v5.4 ETL."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from health_it_pipeline.etl.clinical import build_clinical_tables
from health_it_pipeline.etl.common import (
    build_vocab_lookup,
    create_spark_session,
    load_vocab_tables,
    read_fhir_ndjson,
)
from health_it_pipeline.etl.demographics import build_demographics
from health_it_pipeline.etl.loader import load_omop_tables_to_postgres, resolve_db_credentials
from health_it_pipeline.etl.payers_and_periods import (
    build_observation_period,
    build_payer_plan_period,
)
from health_it_pipeline.etl.providers import build_providers
from health_it_pipeline.etl.visits import build_visits


def transform_fhir_to_omop(
    spark: SparkSession,
    input_path: str,
    vocab_path: str,
) -> dict[str, DataFrame]:
    """Run all Safe Harbor PySpark FHIR R4 -> OMOP CDM v5.4 transformations."""
    concept_df, concept_rel_df = load_vocab_tables(spark, vocab_path)
    vocab_lookup_df = build_vocab_lookup(concept_df, concept_rel_df).cache()

    patients_df = read_fhir_ndjson(spark, input_path, "Patient")
    organizations_df = read_fhir_ndjson(spark, input_path, "Organization")
    practitioners_df = read_fhir_ndjson(spark, input_path, "Practitioner")
    practitioner_roles_df = read_fhir_ndjson(spark, input_path, "PractitionerRole")
    encounters_df = read_fhir_ndjson(spark, input_path, "Encounter")
    conditions_df = read_fhir_ndjson(spark, input_path, "Condition")
    med_requests_df = read_fhir_ndjson(spark, input_path, "MedicationRequest")
    medications_df = read_fhir_ndjson(spark, input_path, "Medication")
    med_admins_df = read_fhir_ndjson(spark, input_path, "MedicationAdministration")
    immunizations_df = read_fhir_ndjson(spark, input_path, "Immunization")
    procedures_df = read_fhir_ndjson(spark, input_path, "Procedure")
    observations_df = read_fhir_ndjson(spark, input_path, "Observation")
    allergies_df = read_fhir_ndjson(spark, input_path, "AllergyIntolerance")
    eob_df = read_fhir_ndjson(spark, input_path, "ExplanationOfBenefit")

    demographics = build_demographics(spark, patients_df, organizations_df)
    person_id_map = demographics.person_id_map.cache()
    org_lookup = demographics.org_lookup.cache()

    providers = build_providers(
        spark, practitioners_df, practitioner_roles_df, org_lookup, vocab_lookup_df
    )
    visits = build_visits(
        spark, encounters_df, person_id_map, providers.provider_lookup, org_lookup
    )
    visit_lookup = visits.visit_lookup.cache()

    clinical = build_clinical_tables(
        spark,
        conditions_df=conditions_df,
        med_requests_df=med_requests_df,
        medications_df=medications_df,
        med_admins_df=med_admins_df,
        immunizations_df=immunizations_df,
        procedures_df=procedures_df,
        observations_df=observations_df,
        allergies_df=allergies_df,
        person_id_map_df=person_id_map,
        visit_lookup_df=visit_lookup,
        vocab_lookup_df=vocab_lookup_df,
    )

    payer_plan_period = build_payer_plan_period(spark, eob_df, person_id_map)
    observation_period = build_observation_period(
        spark,
        demographics.person,
        demographics.death,
        visit_occurrence_df=visits.visit_occurrence,
        condition_occurrence_df=clinical.condition_occurrence,
        drug_exposure_df=clinical.drug_exposure,
        procedure_occurrence_df=clinical.procedure_occurrence,
        measurement_df=clinical.measurement,
        observation_df=clinical.observation,
    )

    return {
        "cdm.location": demographics.location,
        "cdm.care_site": demographics.care_site,
        "cdm.provider": providers.provider,
        "cdm.person": demographics.person,
        "etl_crosswalk.person_id_map": person_id_map,
        "cdm.death": demographics.death,
        "cdm.observation_period": observation_period,
        "cdm.visit_occurrence": visits.visit_occurrence,
        "cdm.visit_detail": visits.visit_detail,
        "cdm.condition_occurrence": clinical.condition_occurrence,
        "cdm.drug_exposure": clinical.drug_exposure,
        "cdm.procedure_occurrence": clinical.procedure_occurrence,
        "cdm.measurement": clinical.measurement,
        "cdm.observation": clinical.observation,
        "cdm.payer_plan_period": payer_plan_period,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="PySpark FHIR R4 -> OMOP CDM v5.4 Safe Harbor ETL & PostgreSQL/Aurora Loader."
    )
    parser.add_argument("--s3-input-path", required=True)
    parser.add_argument("--s3-vocab-path", required=True)
    parser.add_argument("--jdbc-url", default=None)
    parser.add_argument("--db-user", default=None)
    parser.add_argument("--db-password", default=None)
    parser.add_argument("--db-secret-arn", default=None)
    parser.add_argument("--sql-dir", type=Path, default=Path("sql/omop_cdm_v54"))
    parser.add_argument("--skip-post-load", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    # parse_known_args ignores AWS Glue system flags (--JOB_NAME, --JOB_RUN_ID, --TempDir, etc.)
    args, _ = _build_parser().parse_known_args(argv)
    spark = create_spark_session()
    try:
        creds = resolve_db_credentials(
            jdbc_url=args.jdbc_url,
            db_user=args.db_user,
            db_password=args.db_password,
            db_secret_arn=args.db_secret_arn,
        )
        tables = transform_fhir_to_omop(spark, args.s3_input_path, args.s3_vocab_path)
        summary = load_omop_tables_to_postgres(
            spark,
            tables,
            creds,
            sql_dir=args.sql_dir,
            skip_post_load=args.skip_post_load,
        )
        print(json.dumps(summary, indent=2, sort_keys=True))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
