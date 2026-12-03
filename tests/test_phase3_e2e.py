"""Live Phase 3 end-to-end integration test against the local Docker Compose stack.

Marked with ``@pytest.mark.infra`` so default ``uv run pytest`` (invoked by ``./validate_code.sh``)
skips it when containers are stopped, while ``./validate_infra.sh iac`` executes it end-to-end.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql

REPO_ROOT = Path(__file__).resolve().parent.parent

REQUIRED_NON_EMPTY_TABLES: tuple[tuple[str, str], ...] = (
    ("cdm", "location"),
    ("cdm", "care_site"),
    ("cdm", "provider"),
    ("cdm", "person"),
    ("etl_crosswalk", "person_id_map"),
    ("cdm", "observation_period"),
    ("cdm", "visit_occurrence"),
    ("cdm", "visit_detail"),
    ("cdm", "condition_occurrence"),
    ("cdm", "drug_exposure"),
    ("cdm", "procedure_occurrence"),
    ("cdm", "measurement"),
    ("cdm", "observation"),
    ("cdm", "payer_plan_period"),
    ("cdm", "cdm_source"),
)


def _pg_connect() -> psycopg.Connection[tuple[Any, ...]]:
    return psycopg.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", os.environ.get("PGPORT", "5432"))),
        dbname=os.environ.get("POSTGRES_DB", "omop"),
        user=os.environ.get("POSTGRES_USER", "omop_admin"),
        password=os.environ.get("POSTGRES_PASSWORD", "localdev_omop_change_me"),
    )


def _query_row_counts(conn: psycopg.Connection[tuple[Any, ...]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    with conn.cursor() as cur:
        for schema, table in REQUIRED_NON_EMPTY_TABLES:
            cur.execute(
                sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                    sql.Identifier(schema), sql.Identifier(table)
                )
            )
            row = cur.fetchone()
            counts[f"{schema}.{table}"] = int(row[0]) if row else 0
    return counts


@pytest.mark.infra
def test_phase3_end_to_end_pipeline_safe_harbor_and_idempotency() -> None:
    """Run Athena fixture load -> HAPI FHIR $export -> Glue 5.0 ETL -> PostgreSQL 16 twice."""
    # Ensure a small Synthea cohort exists on disk if running in a fresh CI runner
    patient_ndjson = REPO_ROOT / "data" / "synthea" / "fhir" / "Patient.ndjson"
    if not patient_ndjson.exists():
        subprocess.run(
            ["./scripts/generate_synthea.sh", "10"],
            cwd=REPO_ROOT,
            check=True,
            timeout=300,
        )

    # Use isolated E2E bucket names so repeated `./validate_infra.sh iac` runs never collide
    # with `iac/tests/localstack.tftest.hcl`'s `dev` bucket creation in LocalStack.
    env = {
        **os.environ,
        "RUN_ID": "e2e",
        "HEALTHLAKE_EXPORT_BUCKET": "health-it-pipeline-e2e-healthlake-export-000000000000",
        "GLUE_ASSETS_BUCKET": "health-it-pipeline-e2e-glue-assets-000000000000",
    }

    # 1. Load Athena test fixture into PostgreSQL + LocalStack S3 Parquet
    subprocess.run(
        ["./scripts/load_athena_vocab.sh", "--use-fixtures"],
        cwd=REPO_ROOT,
        env=env,
        check=True,
        timeout=180,
    )

    # 2. Ingest bounded 10-patient cohort into HAPI FHIR -> $export -> LocalStack S3
    subprocess.run(
        ["./scripts/run_fhir_export.sh", "--max-patients", "10", "--run-id", "e2e"],
        cwd=REPO_ROOT,
        env=env,
        check=True,
        timeout=300,
    )

    # 3. Run Glue 5.0 PySpark ETL -> PostgreSQL 16 + post_load PK/FK/index/cdm_source
    subprocess.run(
        ["./scripts/run_etl_local.sh"],
        cwd=REPO_ROOT,
        env=env,
        check=True,
        timeout=300,
    )

    with _pg_connect() as conn:
        first_counts = _query_row_counts(conn)
        for table_name, count in first_counts.items():
            assert count > 0, f"Expected non-zero rows in {table_name}, got {count}"

        # Bounded cohort requested --max-patients 10
        expected_patients = min(
            10,
            sum(
                1
                for line in patient_ndjson.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ),
        )
        assert first_counts["cdm.person"] == expected_patients
        assert first_counts["cdm.person"] == first_counts["etl_crosswalk.person_id_map"]
        assert first_counts["cdm.person"] == first_counts["cdm.observation_period"]
        assert first_counts["cdm.visit_occurrence"] == first_counts["cdm.visit_detail"]

        with conn.cursor() as cur:
            # Verify Athena fixture loaded exact row counts into cdm.concept & concept_relationship
            fixture_dir = REPO_ROOT / "tests" / "fixtures" / "athena"
            expected_concepts = (
                len((fixture_dir / "CONCEPT.csv").read_text(encoding="utf-8").splitlines()) - 1
            )
            expected_rels = (
                len(
                    (fixture_dir / "CONCEPT_RELATIONSHIP.csv")
                    .read_text(encoding="utf-8")
                    .splitlines()
                )
                - 1
            )
            cur.execute("SELECT COUNT(*) FROM cdm.concept")
            assert int((cur.fetchone() or (0,))[0]) == expected_concepts
            cur.execute("SELECT COUNT(*) FROM cdm.concept_relationship")
            assert int((cur.fetchone() or (0,))[0]) == expected_rels

            # Verify unescaped-quote row 1596977 loaded intact via PostgreSQL COPY
            cur.execute("SELECT concept_name FROM cdm.concept WHERE concept_id = 1596977")
            quote_row = cur.fetchone()
            assert quote_row is not None
            assert '"Regular"' in str(quote_row[0])

            # Confirm live Glue -> S3 Parquet vocabulary join produced non-zero clinical concepts
            cur.execute(
                "SELECT "
                "COUNT(*) FILTER (WHERE measurement_concept_id > 0), "
                "COUNT(*) FILTER (WHERE unit_concept_id > 0) "
                "FROM cdm.measurement"
            )
            mapped_meas, mapped_units = cur.fetchone() or (0, 0)
            assert int(mapped_meas) > 0, (
                "Expected non-zero mapped measurement_concept_id rows from S3 Parquet vocab join"
            )
            assert int(mapped_units) > 0, (
                "Expected non-zero mapped unit_concept_id rows from S3 Parquet vocab join"
            )

            # Capture key-level crosswalk mapping for idempotency verification
            cur.execute(
                "SELECT person_id, fhir_patient_id "
                "FROM etl_crosswalk.person_id_map ORDER BY person_id"
            )
            first_person_map = cur.fetchall()

            # Verify OHDSI PKs and FKs from post_load/ are active
            cur.execute(
                "SELECT COUNT(*) FROM pg_constraint "
                "WHERE connamespace = 'cdm'::regnamespace AND contype = 'p'"
            )
            pk_count = int((cur.fetchone() or (0,))[0])
            assert pk_count >= 25, f"Expected >= 25 OMOP PK constraints, found {pk_count}"

            cur.execute(
                "SELECT COUNT(*) FROM pg_constraint "
                "WHERE connamespace = 'cdm'::regnamespace "
                "AND contype = 'f' AND convalidated = true"
            )
            fk_count = int((cur.fetchone() or (0,))[0])
            assert fk_count >= 150, (
                f"Expected >= 150 validated OMOP FK constraints, found {fk_count}"
            )

            # HIPAA Safe Harbor SQL assertions
            cur.execute(
                "SELECT COUNT(*) FROM cdm.person WHERE person_source_value IS NOT NULL"
            )
            assert int((cur.fetchone() or (0,))[0]) == 0

            cur.execute(
                "SELECT COUNT(*) FROM cdm.location "
                "WHERE address_1 IS NOT NULL OR address_2 IS NOT NULL "
                "OR latitude IS NOT NULL OR longitude IS NOT NULL OR LENGTH(zip) > 3"
            )
            assert int((cur.fetchone() or (0,))[0]) == 0

            # Verify cdm_source metadata including loaded vocabulary_version
            cur.execute(
                "SELECT cdm_version, cdm_version_concept_id, vocabulary_version "
                "FROM cdm.cdm_source"
            )
            cdm_src = cur.fetchone()
            assert cdm_src == ("v5.4", 756265, "v5.0 2025-01-01")

    # 4. Full vocab + ETL reload idempotency after post_load PK/FK/indexes are active
    subprocess.run(
        ["./scripts/load_athena_vocab.sh", "--use-fixtures"],
        cwd=REPO_ROOT,
        env=env,
        check=True,
        timeout=180,
    )
    subprocess.run(
        ["./scripts/run_etl_local.sh"],
        cwd=REPO_ROOT,
        env=env,
        check=True,
        timeout=300,
    )

    with _pg_connect() as conn:
        second_counts = _query_row_counts(conn)
        assert second_counts == first_counts, (
            f"ETL re-run is not idempotent:\n  first={first_counts}\n  second={second_counts}"
        )
        with conn.cursor() as cur:
            cur.execute(
                "SELECT person_id, fhir_patient_id "
                "FROM etl_crosswalk.person_id_map ORDER BY person_id"
            )
            second_person_map = cur.fetchall()
        assert second_person_map == first_person_map, (
            "person_id_map (person_id, fhir_patient_id) mappings changed across ETL re-run"
        )
