"""Idempotent full-refresh JDBC loader and post-load OHDSI DDL lifecycle runner.

Uses Spark's JVM JDBC driver (`org.postgresql.Driver`) so the module runs cleanly inside
AWS Glue 5.0 and the local `aws-glue-libs:5` container with zero extra Python DB drivers.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import boto3
from pyspark.sql import DataFrame, SparkSession

# Strict referential-integrity load order for OMOP CDM v5.4 + Safe Harbor crosswalk
LOAD_ORDER: tuple[str, ...] = (
    "cdm.location",
    "cdm.care_site",
    "cdm.provider",
    "cdm.person",
    "etl_crosswalk.person_id_map",
    "cdm.death",
    "cdm.observation_period",
    "cdm.visit_occurrence",
    "cdm.visit_detail",
    "cdm.condition_occurrence",
    "cdm.drug_exposure",
    "cdm.procedure_occurrence",
    "cdm.measurement",
    "cdm.observation",
    "cdm.payer_plan_period",
)

POST_LOAD_SQL_FILES: tuple[str, ...] = (
    "omop_cdm_v54_primary_keys.sql",
    "omop_cdm_v54_constraints.sql",
    "omop_cdm_v54_indices.sql",
)


@dataclass(frozen=True)
class DbCredentials:
    jdbc_url: str
    user: str
    password: str


def resolve_db_credentials(
    *,
    jdbc_url: str | None = None,
    db_user: str | None = None,
    db_password: str | None = None,
    db_secret_arn: str | None = None,
    aws_region: str | None = None,
    secrets_client: Any | None = None,
) -> DbCredentials:
    """Resolve JDBC connection credentials from AWS Secrets Manager or CLI/env parameters."""
    if db_secret_arn:
        region = aws_region or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
        client = secrets_client or boto3.client("secretsmanager", region_name=region)
        resp = client.get_secret_value(SecretId=db_secret_arn)
        secret_str = resp.get("SecretString")
        if not secret_str:
            raise ValueError(f"Secret {db_secret_arn} did not contain SecretString")
        secret = json.loads(secret_str)
        user = str(secret.get("username") or db_user or "")
        password = str(secret.get("password") or "")
        if not jdbc_url:
            host = secret.get("host")
            port = secret.get("port", 5432)
            dbname = secret.get("dbname", "omop")
            if not host:
                raise ValueError("jdbc_url or secret 'host' must be provided")
            jdbc_url = f"jdbc:postgresql://{host}:{port}/{dbname}"
        return DbCredentials(jdbc_url=jdbc_url, user=user, password=password)

    resolved_url = jdbc_url or _default_jdbc_url_from_env()
    resolved_user = db_user or os.environ.get("PGUSER") or os.environ.get("POSTGRES_USER") or ""
    resolved_password = (
        db_password or os.environ.get("PGPASSWORD") or os.environ.get("POSTGRES_PASSWORD") or ""
    )
    if not resolved_url or not resolved_user:
        raise ValueError("Database JDBC URL and user are required when --db-secret-arn is not set")
    return DbCredentials(jdbc_url=resolved_url, user=resolved_user, password=resolved_password)


def _default_jdbc_url_from_env() -> str:
    host = os.environ.get("PGHOST") or os.environ.get("POSTGRES_HOST") or "localhost"
    port = os.environ.get("PGPORT") or os.environ.get("POSTGRES_PORT") or "5432"
    db = os.environ.get("PGDATABASE") or os.environ.get("POSTGRES_DB") or "omop"
    return f"jdbc:postgresql://{host}:{port}/{db}"


def _open_jdbc_connection(spark: SparkSession, creds: DbCredentials) -> Any:
    """Open a raw java.sql.Connection via Spark's JVM DriverManager."""
    jvm: Any = getattr(spark, "_jvm", None)
    if jvm is None:
        raise RuntimeError("Spark JVM is not initialized")
    jvm.java.lang.Class.forName("org.postgresql.Driver")
    return jvm.java.sql.DriverManager.getConnection(creds.jdbc_url, creds.user, creds.password)


def resolve_sql_script_path(sql_dir: Path, filename: str) -> Path:
    """Resolve a post-load SQL script across local repo layout and flat AWS Glue --extra-files."""
    candidates = (
        sql_dir / "post_load" / filename,
        sql_dir / filename,
        Path.cwd() / filename,
    )
    for candidate in candidates:
        if candidate.exists():
            return candidate
    raise FileNotFoundError(f"SQL script not found: {candidates[0]}")


def execute_sql_script(spark: SparkSession, creds: DbCredentials, sql_path: Path) -> None:
    """Execute a SQL script file against PostgreSQL via JVM JDBC."""
    if not sql_path.exists():
        raise FileNotFoundError(f"SQL script not found: {sql_path}")
    sql_text = sql_path.read_text(encoding="utf-8")
    conn = _open_jdbc_connection(spark, creds)
    try:
        conn.setAutoCommit(True)
        stmt = conn.createStatement()
        try:
            stmt.execute(sql_text)
        finally:
            stmt.close()
    finally:
        conn.close()


def seed_cdm_source_via_jdbc(spark: SparkSession, creds: DbCredentials) -> str:
    """Seed `cdm.cdm_source` using the loaded vocabulary_version from `cdm.vocabulary`."""
    conn = _open_jdbc_connection(spark, creds)
    try:
        conn.setAutoCommit(False)
        vocab_version = "v5.0 (unloaded)"
        stmt = conn.createStatement()
        try:
            rs = stmt.executeQuery(
                "SELECT vocabulary_version FROM cdm.vocabulary "
                "WHERE vocabulary_id = 'None' LIMIT 1"
            )
            try:
                if rs.next():
                    val = rs.getString(1)
                    if val:
                        vocab_version = str(val).strip()[:20]
            finally:
                rs.close()
            stmt.execute("TRUNCATE TABLE cdm.cdm_source")
        finally:
            stmt.close()

        insert_sql = """
            INSERT INTO cdm.cdm_source (
                cdm_source_name,
                cdm_source_abbreviation,
                cdm_holder,
                source_description,
                source_documentation_reference,
                cdm_etl_reference,
                source_release_date,
                cdm_release_date,
                cdm_version,
                cdm_version_concept_id,
                vocabulary_version
            )
            VALUES (
                'Health IT Pipeline (Synthea FHIR R4)',
                'HEALTH_IT_SYNTHEA',
                'health-it-pipeline',
                'Synthetic HL7 FHIR R4 patient cohort generated by Synthea '
                || 'and transformed to OMOP CDM v5.4 via PySpark.',
                'https://github.com/synthetichealth/synthea',
                'docs/ohdsi/fhir_r4_crosswalk.md',
                CURRENT_DATE,
                CURRENT_DATE,
                'v5.4',
                756265,
                ?
            )
        """
        pstmt = conn.prepareStatement(insert_sql)
        try:
            pstmt.setString(1, vocab_version)
            pstmt.executeUpdate()
        finally:
            pstmt.close()
        conn.commit()
        return vocab_version
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def load_omop_tables_to_postgres(
    spark: SparkSession,
    tables: dict[str, DataFrame],
    creds: DbCredentials,
    *,
    sql_dir: Path = Path("sql/omop_cdm_v54"),
    skip_post_load: bool = False,
) -> dict[str, Any]:
    """Perform an idempotent full-refresh JDBC load of all OMOP CDM v5.4 tables."""
    # 1. Pre-load: drop constraints/indexes & truncate clinical + crosswalk tables
    execute_sql_script(
        spark,
        creds,
        resolve_sql_script_path(sql_dir, "drop_constraints_for_refresh.sql"),
    )

    # 2. Referential-order JDBC append writes
    row_counts: dict[str, int] = {}
    jdbc_options = {
        "url": creds.jdbc_url,
        "user": creds.user,
        "password": creds.password,
        "driver": "org.postgresql.Driver",
        "batchsize": "5000",
    }

    for table_name in LOAD_ORDER:
        df = tables.get(table_name)
        if df is None:
            row_counts[table_name] = 0
            continue
        count = df.count()
        row_counts[table_name] = count
        if count == 0:
            continue
        (
            df.write.format("jdbc")
            .options(**jdbc_options)
            .option("dbtable", table_name)
            .mode("append")
            .save()
        )

    vocab_version: str | None = None
    if not skip_post_load:
        # 3. Seed cdm_source & apply OHDSI primary keys, foreign key constraints, and indexes
        vocab_version = seed_cdm_source_via_jdbc(spark, creds)
        for filename in POST_LOAD_SQL_FILES:
            execute_sql_script(spark, creds, resolve_sql_script_path(sql_dir, filename))

    return {
        "row_counts": row_counts,
        "post_load_applied": not skip_post_load,
        "vocabulary_version": vocab_version,
    }
