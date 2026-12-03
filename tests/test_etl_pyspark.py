"""Fast local SparkSession unit tests for Safe Harbor PySpark FHIR R4 -> OMOP CDM v5.4 ETL."""

from __future__ import annotations

import datetime
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from health_it_pipeline.etl.common import create_spark_session
from health_it_pipeline.etl.fhir_to_omop import transform_fhir_to_omop
from health_it_pipeline.etl.loader import resolve_db_credentials

FIXTURE_FHIR_DIR = Path(__file__).parent / "fixtures" / "fhir"
FIXTURE_ATHENA_DIR = Path(__file__).parent / "fixtures" / "athena"


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = create_spark_session(
        app_name="test-health-it-pipeline-etl",
        master="local[2]",
    )
    session.conf.set("spark.sql.shuffle.partitions", "2")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def omop_tables(spark: SparkSession) -> dict[str, DataFrame]:
    return transform_fhir_to_omop(spark, str(FIXTURE_FHIR_DIR), str(FIXTURE_ATHENA_DIR))


def test_safe_harbor_deidentification_enforced(omop_tables: dict[str, DataFrame]) -> None:
    persons = omop_tables["cdm.person"].collect()
    assert len(persons) == 2
    for row in persons:
        assert row["person_source_value"] is None
        assert row["gender_concept_id"] in {8507, 8532}

    id_map = {
        r["fhir_patient_id"]: r["person_id"]
        for r in omop_tables["etl_crosswalk.person_id_map"].collect()
    }
    assert set(id_map.keys()) == {"pat-001", "pat-002"}

    locations = omop_tables["cdm.location"].collect()
    assert len(locations) == 2
    for loc in locations:
        assert loc["address_1"] is None
        assert loc["address_2"] is None
        assert loc["latitude"] is None
        assert loc["longitude"] is None
        assert loc["zip"] in {"021", "941"}
        assert len(loc["zip"]) == 3
        # Ensure street address and 5-digit ZIP never leak into location_source_value
        assert "Secret" not in (loc["location_source_value"] or "")
        assert "02115" not in (loc["location_source_value"] or "")


def test_surrogate_keys_are_deterministic_positive_32bit_ints(
    spark: SparkSession,
    omop_tables: dict[str, DataFrame],
) -> None:
    second_run = transform_fhir_to_omop(spark, str(FIXTURE_FHIR_DIR), str(FIXTURE_ATHENA_DIR))

    map1 = sorted(
        (r["fhir_patient_id"], r["person_id"])
        for r in omop_tables["etl_crosswalk.person_id_map"].collect()
    )
    map2 = sorted(
        (r["fhir_patient_id"], r["person_id"])
        for r in second_run["etl_crosswalk.person_id_map"].collect()
    )
    assert map1 == map2
    for _, pid in map1:
        assert 1 <= pid < 2**31


def test_provider_and_visit_reference_resolution(omop_tables: dict[str, DataFrame]) -> None:
    providers = omop_tables["cdm.provider"].collect()
    assert len(providers) == 1
    prov = providers[0]
    assert prov["npi"] == "1234567890"
    assert prov["specialty_concept_id"] == 38004456
    assert prov["care_site_id"] is not None

    visits = omop_tables["cdm.visit_occurrence"].collect()
    assert len(visits) == 3
    visit_concepts = {v["visit_concept_id"] for v in visits}
    assert visit_concepts == {9201, 9202, 9203}
    assert all(v["care_site_id"] is not None for v in visits)

    visit_details = omop_tables["cdm.visit_detail"].collect()
    assert len(visit_details) == len(visits)


def test_condition_maps_to_and_unmapped_fallback(omop_tables: dict[str, DataFrame]) -> None:
    conditions = {
        r["condition_source_value"]: r for r in omop_tables["cdm.condition_occurrence"].collect()
    }
    assert set(conditions.keys()) == {"59621000", "I10", "999999999"}
    # Direct SNOMED standard concept
    assert conditions["59621000"]["condition_concept_id"] == 320128
    # Non-standard ICD-10-CM I10 -> 'Maps to' -> standard SNOMED 320128
    assert conditions["I10"]["condition_source_concept_id"] == 1569171
    assert conditions["I10"]["condition_concept_id"] == 320128
    # Unmapped code -> concept_id = 0, source_value preserved
    assert conditions["999999999"]["condition_concept_id"] == 0
    assert conditions["999999999"]["condition_source_concept_id"] == 0


def test_drug_exposure_resolves_medication_reference_and_immunization(
    omop_tables: dict[str, DataFrame],
) -> None:
    drugs = omop_tables["cdm.drug_exposure"].collect()
    assert len(drugs) == 4  # 2 MedicationRequest + 1 MedicationAdministration + 1 Immunization
    by_code = {(r["drug_source_value"], r["drug_type_concept_id"]): r for r in drugs}

    # MedicationRequest with medicationReference -> Medication/med-001 (RxNorm 860975 -> 19078552)
    ref_rx = by_code[("860975", 32838)]
    assert ref_rx["drug_concept_id"] == 19078552
    assert ref_rx["refills"] is None
    assert ref_rx["drug_exposure_end_date"] == ref_rx["drug_exposure_start_date"]

    # Inline MedicationRequest RxNorm 314076 -> 40162359
    assert by_code[("314076", 32838)]["drug_concept_id"] == 40162359
    # MedicationAdministration
    assert by_code[("314076", 32818)]["drug_concept_id"] == 40162359
    # Immunization CVX 140 -> 40213154
    assert by_code[("140", 32818)]["drug_concept_id"] == 40213154


def test_observation_component_explosion_and_domain_routing(
    omop_tables: dict[str, DataFrame],
) -> None:
    measurements = {
        r["measurement_source_value"]: r for r in omop_tables["cdm.measurement"].collect()
    }
    # BP panel exploded into systolic (8480-6) & diastolic (8462-4) + HbA1c (4548-4)
    assert set(measurements.keys()) == {"8480-6", "8462-4", "4548-4"}
    assert measurements["8480-6"]["measurement_concept_id"] == 3004249
    assert measurements["8480-6"]["value_as_number"] == 128.0
    assert measurements["8480-6"]["unit_concept_id"] == 8876
    assert measurements["8462-4"]["measurement_concept_id"] == 3012888
    assert measurements["8462-4"]["value_as_number"] == 82.0
    assert measurements["4548-4"]["unit_concept_id"] == 8554

    observations = {
        r["observation_source_value"]: r for r in omop_tables["cdm.observation"].collect()
    }
    # Tobacco smoking status (LOINC Observation domain) + AllergyIntolerance (SNOMED)
    assert set(observations.keys()) == {"72166-2", "91935009"}
    assert observations["72166-2"]["observation_concept_id"] == 40766945
    assert observations["72166-2"]["value_as_concept_id"] == 40766929
    assert observations["72166-2"]["visit_occurrence_id"] is None
    assert observations["91935009"]["observation_concept_id"] == 4188027


def test_procedures_payers_and_observation_period_clamping(
    omop_tables: dict[str, DataFrame],
) -> None:
    procs = {
        r["procedure_source_value"]: r for r in omop_tables["cdm.procedure_occurrence"].collect()
    }
    assert procs["430193006"]["procedure_concept_id"] == 40481919
    assert procs["D0120"]["procedure_concept_id"] == 2000000001

    payers = {r["payer_source_value"] for r in omop_tables["cdm.payer_plan_period"].collect()}
    assert payers == {"Blue Cross Blue Shield", "Medicare"}

    id_map = {
        r["fhir_patient_id"]: r["person_id"]
        for r in omop_tables["etl_crosswalk.person_id_map"].collect()
    }
    obs_periods = {
        r["person_id"]: r for r in omop_tables["cdm.observation_period"].collect()
    }
    # pat-002 died 2024-06-01 with an encounter on 2024-07-01 -> clamp end_date to death_date
    pat2_period = obs_periods[id_map["pat-002"]]
    assert pat2_period["observation_period_end_date"] == datetime.date(2024, 6, 1)
    start_d = pat2_period["observation_period_start_date"]
    assert start_d <= pat2_period["observation_period_end_date"]


def test_resolve_db_credentials_from_mocked_secrets_manager() -> None:
    class _FakeSecretsClient:
        def get_secret_value(self, *, SecretId: str) -> dict[str, Any]:
            assert SecretId == "arn:aws:secretsmanager:us-east-1:123456789012:secret:omop"
            return {
                "SecretString": json.dumps(
                    {
                        "username": "omop_admin",
                        "password": "ephemeral-test-value",
                        "host": "aurora.internal",
                        "port": 5432,
                        "dbname": "omop",
                    }
                )
            }

    creds = resolve_db_credentials(
        db_secret_arn="arn:aws:secretsmanager:us-east-1:123456789012:secret:omop",
        secrets_client=_FakeSecretsClient(),
    )
    assert creds.jdbc_url == "jdbc:postgresql://aurora.internal:5432/omop"
    assert creds.user == "omop_admin"
    assert creds.password == "ephemeral-test-value"
