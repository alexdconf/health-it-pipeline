"""Live smoke tests for the Phase 2 local Docker Compose & LocalStack validation stack.

Marked with ``@pytest.mark.infra`` so default ``uv run pytest`` (invoked by ``./validate_code.sh``)
passes cleanly when containers are stopped, while ``./validate_infra.sh iac`` runs this suite
unconditionally against the running stack.
"""

from __future__ import annotations

import json
import os
import subprocess
import urllib.request
from typing import Any

import pytest

LOCALSTACK_PORT = os.environ.get("LOCALSTACK_PORT", "4566")
HAPI_FHIR_PORT = os.environ.get("HAPI_FHIR_PORT", "8080")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "omop")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "omop_admin")

REQUIRED_OMOP_TABLES = {
    "person",
    "death",
    "location",
    "care_site",
    "provider",
    "observation_period",
    "visit_occurrence",
    "condition_occurrence",
    "drug_exposure",
    "procedure_occurrence",
    "measurement",
    "observation",
    "payer_plan_period",
    "concept",
    "concept_relationship",
    "cdm_source",
}


def _http_get_json(url: str, timeout: float = 10.0) -> tuple[int, dict[str, Any]]:
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        status = int(resp.status)
        payload = json.loads(resp.read().decode("utf-8"))
        return status, payload


@pytest.mark.infra
def test_localstack_services_healthy() -> None:
    """LocalStack health endpoint reports s3, iam, and stepfunctions running/available."""
    status, payload = _http_get_json(f"http://localhost:{LOCALSTACK_PORT}/_localstack/health")
    assert status == 200
    services = payload.get("services", {})
    for service in ("s3", "iam", "stepfunctions"):
        assert services.get(service) in {"running", "available"}, (
            f"Expected LocalStack service '{service}' to be running/available, "
            f"got: {services.get(service)!r}"
        )


@pytest.mark.infra
def test_hapi_fhir_r4_metadata() -> None:
    """HAPI FHIR serves a FHIR R4 CapabilityStatement at /fhir/metadata."""
    status, payload = _http_get_json(f"http://localhost:{HAPI_FHIR_PORT}/fhir/metadata")
    assert status == 200
    assert payload.get("resourceType") == "CapabilityStatement"
    fhir_version = str(payload.get("fhirVersion", ""))
    assert fhir_version.startswith("4.0"), f"Expected FHIR R4 (4.0.x), got {fhir_version!r}"


@pytest.mark.infra
def test_postgres_omop_cdm_v54_schemas_and_tables() -> None:
    """PostgreSQL 16 exposes `cdm` (with core OMOP CDM v5.4 tables) and `results` schemas."""
    schema_query = (
        "SELECT schema_name FROM information_schema.schemata "
        "WHERE schema_name IN ('cdm', 'results');"
    )
    schema_proc = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            POSTGRES_USER,
            "-d",
            POSTGRES_DB,
            "-tAc",
            schema_query,
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=15,
    )
    schemas = {line.strip() for line in schema_proc.stdout.splitlines() if line.strip()}
    assert {"cdm", "results"}.issubset(schemas), f"Missing expected schemas; found: {schemas}"

    table_query = (
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'cdm' AND table_type = 'BASE TABLE';"
    )
    table_proc = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            POSTGRES_USER,
            "-d",
            POSTGRES_DB,
            "-tAc",
            table_query,
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=15,
    )
    tables = {line.strip() for line in table_proc.stdout.splitlines() if line.strip()}
    missing = REQUIRED_OMOP_TABLES - tables
    assert not missing, f"Missing required OMOP CDM v5.4 tables in `cdm` schema: {sorted(missing)}"


@pytest.mark.infra
def test_glue_5_spark_and_java_17_runtime() -> None:
    """AWS Glue 5.0 container runs Spark 3.5 and Java 17."""
    spark_proc = subprocess.run(
        ["docker", "compose", "exec", "-T", "glue", "spark-submit", "--version"],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    spark_output = f"{spark_proc.stdout}\n{spark_proc.stderr}"
    assert "version 3.5." in spark_output, (
        f"Expected Spark 3.5.x in glue container:\n{spark_output}"
    )

    java_proc = subprocess.run(
        ["docker", "compose", "exec", "-T", "glue", "java", "-version"],
        capture_output=True,
        text=True,
        check=True,
        timeout=15,
    )
    java_output = f"{java_proc.stdout}\n{java_proc.stderr}"
    assert 'version "17.' in java_output, f"Expected Java 17 in glue container:\n{java_output}"
