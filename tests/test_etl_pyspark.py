"""Fast local SparkSession unit tests for Safe Harbor PySpark FHIR R4 -> OMOP CDM v5.4 ETL."""

from __future__ import annotations

import datetime
import json
import re
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from health_it_pipeline.etl.common import (
    build_vocab_lookup,
    create_spark_session,
    normalize_s3_path,
    read_fhir_ndjson,
    truncate_varchar,
    truncate_zip_safe_harbor,
)
from health_it_pipeline.etl.fhir_to_omop import transform_fhir_to_omop
from health_it_pipeline.etl.loader import resolve_db_credentials, resolve_sql_script_path
from health_it_pipeline.vocab import build_vocab_parquet_files

FIXTURE_FHIR_DIR = Path(__file__).parent / "fixtures" / "fhir"
FIXTURE_ATHENA_DIR = Path(__file__).parent / "fixtures" / "athena"

FORBIDDEN_PHI_TOKENS: tuple[str, ...] = (
    "pat-001",
    "pat-002",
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

# Natural-key columns per table used to assert (natural_key -> surrogate_id) stability across runs
TABLE_NATURAL_KEYS: dict[str, tuple[str, ...]] = {
    "cdm.location": ("city", "state", "zip"),
    "cdm.care_site": ("care_site_source_value",),
    "cdm.provider": ("npi", "provider_source_value"),
    "cdm.person": ("gender_concept_id", "year_of_birth", "month_of_birth", "day_of_birth"),
    "etl_crosswalk.person_id_map": ("fhir_patient_id",),
    "cdm.death": ("person_id", "death_date"),
    "cdm.observation_period": (
        "person_id",
        "observation_period_start_date",
        "observation_period_end_date",
    ),
    "cdm.visit_occurrence": (
        "person_id",
        "visit_concept_id",
        "visit_start_date",
        "visit_source_value",
    ),
    "cdm.visit_detail": ("person_id", "visit_occurrence_id", "visit_detail_start_date"),
    "cdm.condition_occurrence": (
        "person_id",
        "condition_source_value",
        "condition_start_date",
    ),
    "cdm.drug_exposure": (
        "person_id",
        "drug_source_value",
        "drug_type_concept_id",
        "drug_exposure_start_date",
    ),
    "cdm.procedure_occurrence": ("person_id", "procedure_source_value", "procedure_date"),
    "cdm.measurement": ("person_id", "measurement_source_value", "measurement_date"),
    "cdm.observation": ("person_id", "observation_source_value", "observation_date"),
    "cdm.payer_plan_period": (
        "person_id",
        "payer_source_value",
        "payer_plan_period_start_date",
    ),
}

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
    tmp_path: Path,
) -> None:
    """Verify (natural_key -> surrogate_id) stability when NDJSON input line order is reversed."""
    shuffled_dir = tmp_path / "shuffled_fhir"
    shutil.copytree(FIXTURE_FHIR_DIR, shuffled_dir)
    for filename in (
        "Patient.ndjson",
        "Encounter.ndjson",
        "Condition.ndjson",
        "Observation.ndjson",
    ):
        path = shuffled_dir / filename
        lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
        path.write_text("\n".join(reversed(lines)) + "\n", encoding="utf-8")

    second_run = transform_fhir_to_omop(spark, str(shuffled_dir), str(FIXTURE_ATHENA_DIR))

    for table_name, pk_col in TABLE_PRIMARY_KEYS.items():
        nat_cols = TABLE_NATURAL_KEYS[table_name]
        select_cols = list(dict.fromkeys([*nat_cols, pk_col]))
        pairs_1 = sorted(
            (tuple(r[c] for c in nat_cols), r[pk_col])
            for r in omop_tables[table_name].select(*select_cols).collect()
        )
        pairs_2 = sorted(
            (tuple(r[c] for c in nat_cols), r[pk_col])
            for r in second_run[table_name].select(*select_cols).collect()
        )
        assert pairs_1, f"Expected non-empty primary keys for {table_name}"
        assert pairs_1 == pairs_2, (
            f"Non-deterministic (natural_key -> {pk_col}) mapping in {table_name}"
        )
        ids_1 = [pk for _, pk in pairs_1]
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
        "DUP-CODE-001",
        "STD-NOMAP-001",
        "NONSTD-NOMAP-001",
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
    assert conditions["DEP-STD-001"]["condition_source_concept_id"] == 2000000002
    assert conditions["DEP-STD-001"]["condition_concept_id"] == 0
    # Deprecated source concept mapped via active 'Maps to' -> valid active standard 201826
    assert conditions["DEP-SRC-001"]["condition_source_concept_id"] == 2000000003
    assert conditions["DEP-SRC-001"]["condition_concept_id"] == 201826
    # One-to-many 'Maps to' fan-out deterministically selects lowest standard_concept_id (201826)
    assert conditions["FANOUT-001"]["condition_concept_id"] == 201826
    # Classification concept (standard_concept='C') is not standard -> 0
    assert conditions["CLASS-001"]["condition_source_concept_id"] == 2000000001
    assert conditions["CLASS-001"]["condition_concept_id"] == 0
    # Duplicate (vocabulary_id, concept_code): active row (2000000006 -> 320128) beats deprecated
    assert conditions["DUP-CODE-001"]["condition_source_concept_id"] == 2000000006
    assert conditions["DUP-CODE-001"]["condition_concept_id"] == 320128
    # Active standard concept with NO self-'Maps to' row falls back to source_concept_id
    assert conditions["STD-NOMAP-001"]["condition_source_concept_id"] == 2000000007
    assert conditions["STD-NOMAP-001"]["condition_concept_id"] == 2000000007
    # Non-standard source concept with NO 'Maps to' row preserves source_concept_id, standard=0
    assert conditions["NONSTD-NOMAP-001"]["condition_source_concept_id"] == 2000000008
    assert conditions["NONSTD-NOMAP-001"]["condition_concept_id"] == 0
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
    # BP panel (8480-6, 8462-4), HbA1c (4548-4), unmapped numeric (99999-1), cross-domain XDOM-001
    assert set(measurements.keys()) == {"8480-6", "8462-4", "4548-4", "99999-1", "XDOM-001"}
    assert measurements["8480-6"]["measurement_concept_id"] == 3004249
    assert measurements["8480-6"]["value_as_number"] == 128.0
    assert measurements["8480-6"]["unit_concept_id"] == 8876
    assert measurements["8480-6"]["visit_occurrence_id"] in valid_visit_ids
    assert measurements["8462-4"]["measurement_concept_id"] == 3012888
    assert measurements["8462-4"]["value_as_number"] == 82.0
    assert measurements["4548-4"]["unit_concept_id"] == 8554
    # Unmapped numeric observation routes to measurement (concept_id=0, unmapped UCUM unit=0)
    assert measurements["99999-1"]["measurement_concept_id"] == 0
    assert measurements["99999-1"]["value_as_number"] == 42.5
    assert measurements["99999-1"]["unit_concept_id"] == 0
    assert measurements["99999-1"]["unit_source_value"] == "mg/dL"
    # Cross-domain 'Maps to': Observation-domain source (2000000009) -> Measurement target (3025315)
    assert measurements["XDOM-001"]["measurement_source_concept_id"] == 2000000009
    assert measurements["XDOM-001"]["measurement_concept_id"] == 3025315

    observations = {
        r["observation_source_value"]: r for r in omop_tables["cdm.observation"].collect()
    }
    # Tobacco (72166-2) + Allergy (91935009) + unmapped text (99999-2) + numeric Obs (OBS-NUM-001)
    assert set(observations.keys()) == {"72166-2", "91935009", "99999-2", "OBS-NUM-001"}
    assert observations["72166-2"]["observation_concept_id"] == 40766945
    assert observations["72166-2"]["value_as_concept_id"] == 40766929
    assert observations["72166-2"]["visit_occurrence_id"] is None
    assert observations["91935009"]["observation_concept_id"] == 4188027
    assert observations["99999-2"]["observation_concept_id"] == 0
    assert observations["99999-2"]["value_as_string"] == "Patient reports good sleep"
    assert observations["99999-2"]["visit_occurrence_id"] in valid_visit_ids
    # Known Observation-domain concept with numeric valueQuantity stays in cdm.observation
    assert observations["OBS-NUM-001"]["observation_concept_id"] == 2000000010
    assert observations["OBS-NUM-001"]["value_as_number"] == 7.0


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


def test_build_vocab_lookup_defensively_filters_unfiltered_relationships(
    spark: SparkSession,
) -> None:
    """Verify build_vocab_lookup filters non-'Maps to' and invalid relationships even on raw DF."""
    concept_schema = T.StructType(
        [
            T.StructField("concept_id", T.IntegerType(), False),
            T.StructField("domain_id", T.StringType(), False),
            T.StructField("vocabulary_id", T.StringType(), False),
            T.StructField("standard_concept", T.StringType(), True),
            T.StructField("concept_code", T.StringType(), False),
            T.StructField("invalid_reason", T.StringType(), True),
        ]
    )
    concept_df = spark.createDataFrame(
        [
            (1569171, "Condition", "ICD10CM", None, "I10", None),
            (320128, "Condition", "SNOMED", "S", "59621000", None),
            (201826, "Condition", "SNOMED", "S", "44054006", None),
        ],
        schema=concept_schema,
    )
    rel_schema = T.StructType(
        [
            T.StructField("concept_id_1", T.IntegerType(), False),
            T.StructField("concept_id_2", T.IntegerType(), False),
            T.StructField("relationship_id", T.StringType(), False),
            T.StructField("invalid_reason", T.StringType(), True),
        ]
    )
    unfiltered_rel_df = spark.createDataFrame(
        [
            (1569171, 201826, "Maps to", "D"),  # Deprecated decoy (lower target ID)
            (1569171, 201826, "Is a", None),  # Wrong relationship_id decoy
            (1569171, 320128, "Maps to", None),  # Only valid active 'Maps to'
        ],
        schema=rel_schema,
    )
    lookup = build_vocab_lookup(concept_df, unfiltered_rel_df)
    rows = {
        (r["vocabulary_id"], r["concept_code"]): r["standard_concept_id"]
        for r in lookup.collect()
    }
    assert rows[("ICD10CM", "I10")] == 320128


def test_read_fhir_ndjson_handles_healthlake_hyphenated_and_nested_files(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    (tmp_path / "Patient-0.ndjson").write_text(
        '{"resourceType":"Patient","id":"hl-pat-1"}\n', encoding="utf-8"
    )
    nested_job = tmp_path / "ds-123-FHIR_EXPORT-job-1"
    nested_job.mkdir()
    (nested_job / "Patient-1.ndjson").write_text(
        '{"resourceType":"Patient","id":"hl-pat-2"}\n', encoding="utf-8"
    )
    # Prefix-collision guard: PractitionerRole-0.ndjson must NOT match Practitioner
    (tmp_path / "PractitionerRole-0.ndjson").write_text(
        '{"resourceType":"PractitionerRole","id":"role-99"}\n', encoding="utf-8"
    )

    patients = read_fhir_ndjson(spark, str(tmp_path), "Patient")
    assert patients is not None
    assert {r["id"] for r in patients.select("id").collect()} == {"hl-pat-1", "hl-pat-2"}
    assert read_fhir_ndjson(spark, str(tmp_path), "Practitioner") is None


def test_normalize_s3_path_respects_s3_endpoint_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("S3_ENDPOINT_URL", raising=False)
    assert normalize_s3_path("s3://my-bucket/export/") == "s3://my-bucket/export/"
    monkeypatch.setenv("S3_ENDPOINT_URL", "http://localstack:4566")
    assert normalize_s3_path("s3://my-bucket/export/") == "s3a://my-bucket/export/"
    assert normalize_s3_path("s3a://my-bucket/export/") == "s3a://my-bucket/export/"


def test_resolve_sql_script_path_nested_flat_and_missing(tmp_path: Path) -> None:
    # Nested sql_dir/post_load/<file>
    nested_dir = tmp_path / "nested" / "post_load"
    nested_dir.mkdir(parents=True)
    nested_file = nested_dir / "drop_constraints_for_refresh.sql"
    nested_file.write_text("-- nested", encoding="utf-8")
    assert (
        resolve_sql_script_path(tmp_path / "nested", "drop_constraints_for_refresh.sql")
        == nested_file
    )

    # Flat sql_dir/<file> (AWS Glue --extra-files downloaded into driver working directory)
    flat_dir = tmp_path / "flat"
    flat_dir.mkdir()
    flat_file = flat_dir / "omop_cdm_v54_primary_keys.sql"
    flat_file.write_text("-- flat", encoding="utf-8")
    assert resolve_sql_script_path(flat_dir, "omop_cdm_v54_primary_keys.sql") == flat_file

    # Missing file raises FileNotFoundError
    with pytest.raises(FileNotFoundError, match="SQL script not found"):
        resolve_sql_script_path(tmp_path / "empty", "nonexistent.sql")


def test_truncate_zip_safe_harbor_edge_cases(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            ("02115",),
            ("02115-1234",),
            ("941",),
            ("12",),
            ("ABCDE",),
            ("",),
            (None,),
        ],
        schema=T.StructType([T.StructField("raw_zip", T.StringType(), True)]),
    )
    results = [
        (r["raw_zip"], r["zip3"])
        for r in df.select("raw_zip", truncate_zip_safe_harbor(F.col("raw_zip")).alias("zip3"))
        .collect()
    ]
    assert results == [
        ("02115", "021"),
        ("02115-1234", "021"),
        ("941", "941"),
        ("12", None),
        ("ABCDE", None),
        ("", None),
        (None, None),
    ]


def test_missing_optional_files_and_zero_event_observation_period_fallback(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """When only Patient.ndjson exists, optional tables are empty and observation_period
    falls back to birth_date -> birth_date."""
    (tmp_path / "Patient.ndjson").write_text(
        json.dumps(
            {
                "resourceType": "Patient",
                "id": "pat-zero-events",
                "gender": "female",
                "birthDate": "1992-08-20",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    tables = transform_fhir_to_omop(spark, str(tmp_path), str(FIXTURE_ATHENA_DIR))

    assert tables["cdm.person"].count() == 1
    assert tables["etl_crosswalk.person_id_map"].count() == 1
    for empty_table in (
        "cdm.location",
        "cdm.care_site",
        "cdm.provider",
        "cdm.death",
        "cdm.visit_occurrence",
        "cdm.visit_detail",
        "cdm.condition_occurrence",
        "cdm.drug_exposure",
        "cdm.procedure_occurrence",
        "cdm.measurement",
        "cdm.observation",
        "cdm.payer_plan_period",
    ):
        assert tables[empty_table].count() == 0, f"Expected 0 rows in {empty_table}"

    obs_periods = tables["cdm.observation_period"].collect()
    assert len(obs_periods) == 1
    assert obs_periods[0]["observation_period_start_date"] == datetime.date(1992, 8, 20)
    assert obs_periods[0]["observation_period_end_date"] == datetime.date(1992, 8, 20)


def test_truncate_varchar_enforces_max_length_and_preserves_nulls(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            ("A" * 80,),
            ("B" * 50,),
            ("short",),
            ("",),
            (None,),
        ],
        schema=T.StructType([T.StructField("raw", T.StringType(), True)]),
    )
    results = [
        r["clipped"]
        for r in df.select(truncate_varchar(F.col("raw"), 50).alias("clipped")).collect()
    ]
    assert results == ["A" * 50, "B" * 50, "short", "", None]


def test_output_dataframe_columns_match_postgresql_omop_ddl(
    omop_tables: dict[str, DataFrame],
) -> None:
    """Verify all 15 PySpark output DataFrame schemas match the vendored OMOP CDM v5.4 DDL."""
    sql_dir = Path(__file__).resolve().parent.parent / "sql" / "omop_cdm_v54"
    ddl_text = (sql_dir / "01_create_schemas.sql").read_text(encoding="utf-8") + "\n" + (
        sql_dir / "02_omop_cdm_v54_ddl.sql"
    ).read_text(encoding="utf-8")

    ddl_columns: dict[str, list[str]] = {}
    table_re = re.compile(
        r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-zA-Z0-9_]+\.[a-zA-Z0-9_]+)\s*\((.*?)\)\s*;",
        re.IGNORECASE | re.DOTALL,
    )
    for match in table_re.finditer(ddl_text):
        table_name = match.group(1).lower()
        body = match.group(2)
        cols: list[str] = []
        for raw_line in body.splitlines():
            line = raw_line.strip()
            if not line or line.startswith("--"):
                continue
            col_name = line.split()[0].strip().lower()
            cols.append(col_name)
        ddl_columns[table_name] = cols

    for table_name, df in omop_tables.items():
        assert table_name in ddl_columns, f"Table {table_name} not found in PostgreSQL DDL"
        assert df.columns == ddl_columns[table_name], (
            f"Column mismatch for {table_name}:\n"
            f"  DataFrame: {df.columns}\n"
            f"  DDL:       {ddl_columns[table_name]}"
        )
