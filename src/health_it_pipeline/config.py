"""Typed configuration loaders for local (Docker/LocalStack) and AWS execution."""

from __future__ import annotations

import os
from dataclasses import dataclass

DEFAULT_LOCAL_RAW_FHIR_BUCKET = "health-it-pipeline-dev-raw-fhir-000000000000"
DEFAULT_LOCAL_EXPORT_BUCKET = "health-it-pipeline-dev-healthlake-export-000000000000"
DEFAULT_LOCAL_GLUE_ASSETS_BUCKET = "health-it-pipeline-dev-glue-assets-000000000000"


@dataclass(frozen=True)
class S3Config:
    """S3 connection and bucket settings for LocalStack or AWS."""

    region: str
    raw_fhir_bucket: str
    healthlake_export_bucket: str
    glue_assets_bucket: str
    endpoint_url: str | None = None
    access_key_id: str | None = None
    secret_access_key: str | None = None

    @classmethod
    def from_env(cls, *, local: bool = True) -> S3Config:
        region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1"
        if local:
            localstack_port = os.environ.get("LOCALSTACK_PORT", "4566")
            endpoint_url = (
                os.environ.get("LOCALSTACK_ENDPOINT")
                or os.environ.get("S3_ENDPOINT_URL")
                or os.environ.get("AWS_ENDPOINT_URL")
                or f"http://localhost:{localstack_port}"
            )
            return cls(
                region=region,
                raw_fhir_bucket=os.environ.get("RAW_FHIR_BUCKET", DEFAULT_LOCAL_RAW_FHIR_BUCKET),
                healthlake_export_bucket=os.environ.get(
                    "HEALTHLAKE_EXPORT_BUCKET", DEFAULT_LOCAL_EXPORT_BUCKET
                ),
                glue_assets_bucket=os.environ.get(
                    "GLUE_ASSETS_BUCKET", DEFAULT_LOCAL_GLUE_ASSETS_BUCKET
                ),
                endpoint_url=endpoint_url,
                access_key_id=os.environ.get("AWS_ACCESS_KEY_ID") or "test",
                secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY") or "test",
            )
        return cls(
            region=region,
            raw_fhir_bucket=os.environ.get("RAW_FHIR_BUCKET", ""),
            healthlake_export_bucket=os.environ.get("HEALTHLAKE_EXPORT_BUCKET", ""),
            glue_assets_bucket=os.environ.get("GLUE_ASSETS_BUCKET", ""),
            endpoint_url=None,
            access_key_id=None,
            secret_access_key=None,
        )


@dataclass(frozen=True)
class HapiFhirConfig:
    """Local HAPI FHIR R4 server configuration."""

    base_url: str

    @classmethod
    def from_env(cls) -> HapiFhirConfig:
        explicit = os.environ.get("HAPI_FHIR_BASE_URL")
        if explicit:
            return cls(base_url=explicit.rstrip("/"))
        port = os.environ.get("HAPI_FHIR_PORT", "8080")
        return cls(base_url=f"http://localhost:{port}/fhir")


@dataclass(frozen=True)
class PostgresConfig:
    """PostgreSQL 16 / Amazon Aurora PostgreSQL connection settings."""

    host: str
    port: int
    database: str
    user: str
    password: str

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"

    @classmethod
    def from_env(cls) -> PostgresConfig:
        host = os.environ.get("PGHOST") or os.environ.get("POSTGRES_HOST") or "localhost"
        port_raw = os.environ.get("PGPORT") or os.environ.get("POSTGRES_PORT") or "5432"
        database = os.environ.get("PGDATABASE") or os.environ.get("POSTGRES_DB") or "omop"
        user = os.environ.get("PGUSER") or os.environ.get("POSTGRES_USER") or "omop_admin"
        password = os.environ.get("PGPASSWORD") or os.environ.get("POSTGRES_PASSWORD") or ""
        return cls(
            host=host,
            port=int(port_raw),
            database=database,
            user=user,
            password=password,
        )


@dataclass(frozen=True)
class AwsHealthLakeConfig:
    """AWS HealthLake import/export configuration (AWS target stack)."""

    region: str
    datastore_id: str
    data_access_role_arn: str
    raw_fhir_bucket: str
    healthlake_export_bucket: str
    kms_key_id: str = "alias/aws/s3"
    db_secret_arn: str | None = None

    @classmethod
    def from_env(cls) -> AwsHealthLakeConfig:
        return cls(
            region=os.environ.get("AWS_REGION")
            or os.environ.get("AWS_DEFAULT_REGION")
            or "us-east-1",
            datastore_id=os.environ.get("HEALTHLAKE_DATASTORE_ID", ""),
            data_access_role_arn=os.environ.get("HEALTHLAKE_ROLE_ARN", ""),
            raw_fhir_bucket=os.environ.get("RAW_FHIR_BUCKET", ""),
            healthlake_export_bucket=os.environ.get("HEALTHLAKE_EXPORT_BUCKET", ""),
            kms_key_id=os.environ.get("HEALTHLAKE_KMS_KEY_ID", "alias/aws/s3"),
            db_secret_arn=os.environ.get("DB_SECRET_ARN") or None,
        )
