"""Fast local SparkSession unit tests for Safe Harbor PySpark FHIR R4 -> OMOP CDM v5.4 ETL."""

from __future__ import annotations

import datetime
import json
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from health_it_pipeline.etl.common import create_spark_session
from health_it_pipeline.etl.fhir_to_omop import transform_fhir_to_omop
from health_it_pipeline.etl.loader import resolve_db_credentials
from health_it_pipeline.vocab import build_vocab_parquet_files

FIXTURE_FHIR_DIR = Path(__file__).parent / "fixtures" / "fhir"
FIXTURE_ATHENA_DIR = Path(__file__).parent / "fixtures" / "athena"

FORBIDDEN_PHI_TOKENS: tuple[str, ...] = (
    "Smith",
    "Alice",
    "Jones",
    "Robert",
    "999-11-2222",
    "999-33-4444",
    "555-123-4567",
    "555-987-6543",
    "123 Secret St",
    "456 Private Ave",
    "02115",
    "94107",
)

TABLE_PRIMARY_KEYS: dict[str, str] = {
    "cdm.location": "location_id",
    "cdm.care_site": "care_site_id",
    "cdm.provider": "provider_id",
    "cdm.person": "person_id",
    "etl_crosswalk.person_id_map": "person_id",
    "cdm.death": "person_id",
    "cdm.observation_period": "observation_period_id",
    "cdm.visit_occurrence": "visit_occurrence_id",
    "cdm.visit_detail": "visit_detail_id",
    "cdm.condition_occurrence": "condition_occurrence_id",
    "cdm.drug_exposure": "drug_exposure_id",
    "cdm.procedure_occurrence": "procedure_occurrence_id",
    "cdm.measurement": "measurement_id",
    "cdm.observation": "observation_id",
    "cdm.payer_plan_period": "payer_plan_period_id",
}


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

    # Scan every string column across all cdm.* tables for any leaked PHI token
    for table_name, df in omop_tables.items():
        if not table_name.startswith("cdm."):
            continue
        string_cols = [
            f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)
        ]
        for row in df.select(*string_cols).collect():
            for col_name in string_cols:
                val = row[col_name]
                if val is None:
                    continue
                for token in FORBIDDEN_PHI_TOKENS:
                    assert token not in val, (
                        f"Safe Harbor violation: token {token!r} leaked into "
                        f"{table_name}.{col_name}={val!r}"
                    )


def test_demographics_death_and_care_site_fields(omop_tables: dict[str, DataFrame]) -> None:
    id_map = {
        r["fhir_patient_id"]: r["person_id"]
        for r in omop_tables["etl_crosswalk.person_id_map"].collect()
    }
    persons = {r["person_id"]: r for r in omop_tables["cdm.person"].collect()}

    pat1 = persons[id_map["pat-001"]]
    assert pat1["gender_concept_id"] == 8532
    assert (pat1["year_of_birth"], pat1["month_of_birth"], pat1["day_of_birth"]) == (1980, 5, 15)
    assert pat1["race_concept_id"] == 8527
    assert pat1["ethnicity_concept_id"] == 38003564

    pat2 = persons[id_map["pat-002"]]
    assert pat2["gender_concept_id"] == 8507
    assert (pat2["year_of_birth"], pat2["month_of_birth"], pat2["day_of_birth"]) == (1955, 1, 10)
    assert pat2["race_concept_id"] == 8516
    assert pat2["ethnicity_concept_id"] == 38003563

    # Care site and deduplicated location_id shared by pat-001 and org-001 (Boston|MA|021)
    care_sites = omop_tables["cdm.care_site"].collect()
    assert len(care_sites) == 1
    org1 = care_sites[0]
    assert org1["care_site_name"] == "Boston General Hospital"
    assert org1["care_site_source_value"] == "org-001"
    assert org1["location_id"] is not None
    assert pat1["location_id"] == org1["location_id"]
    assert pat2["location_id"] != pat1["location_id"]

    # Death populated strictly for deceased pat-002
    deaths = omop_tables["cdm.death"].collect()
    assert len(deaths) == 1
    death = deaths[0]
    assert death["person_id"] == id_map["pat-002"]
    assert death["death_date"] == datetime.date(2024, 6, 1)
    assert death["death_type_concept_id"] == 32817


def test_surrogate_keys_are_deterministic_positive_32bit_ints(
    spark: SparkSession,
    omop_tables: dict[str, DataFrame],
) -> None:
    second_run = transform_fhir_to_omop(spark, str(FIXTURE_FHIR_DIR), str(FIXTURE_ATHENA_DIR))

    for table_name, pk_col in TABLE_PRIMARY_KEYS.items():
        ids_1 = sorted(r[pk_col] for r in omop_tables[table_name].select(pk_col).collect())
        ids_2 = sorted(r[pk_col] for r in second_run[table_name].select(pk_col).collect())
        assert ids_1, f"Expected non-empty primary keys for {table_name}"
        assert ids_1 == ids_2, f"Non-deterministic {pk_col} in {table_name}"
        assert len(ids_1) == len(set(ids_1)), f"Duplicate {pk_col} in {table_name}"
        for key_val in ids_1:
            assert isinstance(key_val, int)
            assert 1 <= key_val < 2**31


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

    # Conditional NPI participant references resolve to provider_id on enc-001 (AMB) & enc-002 (IMP)
    by_visit_concept = {v["visit_concept_id"]: v for v in visits}
    assert by_visit_concept[9202]["provider_id"] == prov["provider_id"]
    assert by_visit_concept[9201]["provider_id"] == prov["provider_id"]
    assert by_visit_concept[9203]["provider_id"] is None

    visit_details = omop_tables["cdm.visit_detail"].collect()
    assert len(visit_details) == len(visits)


def test_condition_maps_to_invalid_and_icd10_fallback(omop_tables: dict[str, DataFrame]) -> None:
    valid_visit_ids = {
        r["visit_occurrence_id"] for r in omop_tables["cdm.visit_occurrence"].collect()
    }
    conditions = {
        r["condition_source_value"]: r for r in omop_tables["cdm.condition_occurrence"].collect()
    }
    assert set(conditions.keys()) == {
        "59621000",
        "I10",
        "999999999",
        "E11.9",
        "DEP-STD-001",
        "DEP-SRC-001",
        "FANOUT-001",
        "CLASS-001",
    }
    # All fixture conditions reference valid visits
    assert all(r["visit_occurrence_id"] in valid_visit_ids for r in conditions.values())

    # Direct SNOMED standard concept
    assert conditions["59621000"]["condition_concept_id"] == 320128
    # Non-standard ICD-10-CM I10 -> active 'Maps to' -> standard SNOMED 320128 (ignores 'D' decoy)
    assert conditions["I10"]["condition_source_concept_id"] == 1569171
    assert conditions["I10"]["condition_concept_id"] == 320128
    assert conditions["I10"]["condition_end_date"] == datetime.date(2024, 5, 5)
    # ICD-10 URI with ICD10CM-only code E11.9 -> ICD10->ICD10CM fallback (ignores 'U' decoy)
    assert conditions["E11.9"]["condition_source_concept_id"] == 1567956
    assert conditions["E11.9"]["condition_concept_id"] == 201826
    # Deprecated standard concept (invalid_reason='D') MUST NOT be selected -> 0
    assert conditions["DEP-STD-001"]["condition_source_concept_id"] == 4000002
    assert conditions["DEP-STD-001"]["condition_concept_id"] == 0
    # Deprecated source concept mapped via active 'Maps to' -> valid active standard 201826
    assert conditions["DEP-SRC-001"]["condition_source_concept_id"] == 4000003
    assert conditions["DEP-SRC-001"]["condition_concept_id"] == 201826
    # One-to-many 'Maps to' fan-out deterministically selects lowest standard_concept_id (201826)
    assert conditions["FANOUT-001"]["condition_concept_id"] == 201826
    # Classification concept (standard_concept='C') is not standard -> 0
    assert conditions["CLASS-001"]["condition_source_concept_id"] == 4000001
    assert conditions["CLASS-001"]["condition_concept_id"] == 0
    # Unmapped code -> concept_id = 0, source_value preserved
    assert conditions["999999999"]["condition_concept_id"] == 0
    assert conditions["999999999"]["condition_source_concept_id"] == 0


def test_drug_exposure_resolves_medication_reference_and_immunization(
    omop_tables: dict[str, DataFrame],
) -> None:
    valid_visit_ids = {
        r["visit_occurrence_id"] for r in omop_tables["cdm.visit_occurrence"].collect()
    }
    drugs = omop_tables["cdm.drug_exposure"].collect()
    assert len(drugs) == 4  # 2 MedicationRequest + 1 MedicationAdministration + 1 Immunization
    assert all(r["visit_occurrence_id"] in valid_visit_ids for r in drugs)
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
    valid_visit_ids = {
        r["visit_occurrence_id"] for r in omop_tables["cdm.visit_occurrence"].collect()
    }
    measurements = {
        r["measurement_source_value"]: r for r in omop_tables["cdm.measurement"].collect()
    }
    # BP panel (8480-6, 8462-4) + HbA1c (4548-4) + unmapped numeric fallback (99999-1)
    assert set(measurements.keys()) == {"8480-6", "8462-4", "4548-4", "99999-1"}
    assert measurements["8480-6"]["measurement_concept_id"] == 3004249
    assert measurements["8480-6"]["value_as_number"] == 128.0
    assert measurements["8480-6"]["unit_concept_id"] == 8876
    assert measurements["8480-6"]["visit_occurrence_id"] in valid_visit_ids
    assert measurements["8462-4"]["measurement_concept_id"] == 3012888
    assert measurements["8462-4"]["value_as_number"] == 82.0
    assert measurements["4548-4"]["unit_concept_id"] == 8554
    # Unmapped numeric observation routes to measurement with concept_id = 0
    assert measurements["99999-1"]["measurement_concept_id"] == 0
    assert measurements["99999-1"]["value_as_number"] == 42.5

    observations = {
        r["observation_source_value"]: r for r in omop_tables["cdm.observation"].collect()
    }
    # Tobacco smoking status (72166-2) + AllergyIntolerance (91935009) + unmapped text (99999-2)
    assert set(observations.keys()) == {"72166-2", "91935009", "99999-2"}
    assert observations["72166-2"]["observation_concept_id"] == 40766945
    assert observations["72166-2"]["value_as_concept_id"] == 40766929
    assert observations["72166-2"]["visit_occurrence_id"] is None
    assert observations["91935009"]["observation_concept_id"] == 4188027
    assert observations["99999-2"]["observation_concept_id"] == 0
    assert observations["99999-2"]["value_as_string"] == "Patient reports good sleep"
    assert observations["99999-2"]["visit_occurrence_id"] in valid_visit_ids


def test_procedures_payers_and_observation_period_clamping(
    omop_tables: dict[str, DataFrame],
) -> None:
    valid_visit_ids = {
        r["visit_occurrence_id"] for r in omop_tables["cdm.visit_occurrence"].collect()
    }
    procs = {
        r["procedure_source_value"]: r for r in omop_tables["cdm.procedure_occurrence"].collect()
    }
    assert procs["430193006"]["procedure_concept_id"] == 40481919
    assert procs["430193006"]["procedure_end_date"] == datetime.date(2024, 1, 10)
    assert procs["430193006"]["visit_occurrence_id"] in valid_visit_ids
    assert procs["D0120"]["procedure_concept_id"] == 2110315
    assert procs["D0120"]["procedure_end_date"] is None
    assert procs["D0120"]["visit_occurrence_id"] in valid_visit_ids

    payers = {
        r["payer_source_value"]: r for r in omop_tables["cdm.payer_plan_period"].collect()
    }
    assert set(payers.keys()) == {"Blue Cross Blue Shield", "Medicare"}
    assert payers["Blue Cross Blue Shield"]["payer_plan_period_start_date"] == datetime.date(
        2024, 1, 1
    )
    assert payers["Blue Cross Blue Shield"]["payer_plan_period_end_date"] == datetime.date(
        2024, 12, 31
    )
    assert payers["Medicare"]["payer_plan_period_start_date"] == datetime.date(2024, 1, 1)
    assert payers["Medicare"]["payer_plan_period_end_date"] == datetime.date(2024, 6, 1)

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


def test_parquet_vocab_path_matches_tsv_outputs(
    spark: SparkSession,
    omop_tables: dict[str, DataFrame],
    tmp_path: Path,
) -> None:
    """Verify the production Parquet vocab branch produces identical OMOP outputs as raw TSVs."""
    raw_out = tmp_path / "raw_parquet"
    parquet_files = build_vocab_parquet_files(FIXTURE_ATHENA_DIR, raw_out)

    staged_vocab_dir = tmp_path / "staged_vocab"
    (staged_vocab_dir / "concept").mkdir(parents=True)
    (staged_vocab_dir / "concept_relationship").mkdir(parents=True)
    shutil.copy(parquet_files["concept"], staged_vocab_dir / "concept" / "part-00000.parquet")
    shutil.copy(
        parquet_files["concept_relationship"],
        staged_vocab_dir / "concept_relationship" / "part-00000.parquet",
    )

    parquet_tables = transform_fhir_to_omop(spark, str(FIXTURE_FHIR_DIR), str(staged_vocab_dir))

    for table_name, pk_col in TABLE_PRIMARY_KEYS.items():
        if table_name == "etl_crosswalk.person_id_map":
            tsv_rows = sorted(
                omop_tables[table_name].select("person_id", "fhir_patient_id").collect()
            )
            pq_rows = sorted(
                parquet_tables[table_name].select("person_id", "fhir_patient_id").collect()
            )
        else:
            tsv_rows = [r.asDict() for r in omop_tables[table_name].orderBy(pk_col).collect()]
            pq_rows = [r.asDict() for r in parquet_tables[table_name].orderBy(pk_col).collect()]
        assert pq_rows == tsv_rows, f"Parquet vs TSV mismatch in {table_name}"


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
