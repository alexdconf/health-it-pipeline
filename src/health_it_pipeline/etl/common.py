"""Shared PySpark helpers: SparkSession factory, 32-bit surrogate keys, FHIR readers,
reference parsers, Athena vocabulary lookup, and HIPAA Safe Harbor guards.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from pyspark.errors.exceptions.base import AnalysisException
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# FHIR coding.system URI -> OMOP vocabulary_id(s)
SYSTEM_TO_VOCABULARY: dict[str, str] = {
    "http://snomed.info/sct": "SNOMED",
    "http://loinc.org": "LOINC",
    "http://www.nlm.nih.gov/research/umls/rxnorm": "RxNorm",
    "http://hl7.org/fhir/sid/cvx": "CVX",
    "http://hl7.org/fhir/sid/icd-10-cm": "ICD10CM",
    "http://hl7.org/fhir/sid/icd-10": "ICD10",
    "http://www.ada.org/cdt": "CDT",
    "http://unitsofmeasure.org": "UCUM",
    "http://nucc.org/provider-taxonomy": "NUCC",
}

# Hardcoded OMOP standard concept IDs
CONCEPT_NO_MATCH = 0
CONCEPT_TYPE_EHR = 32817
CONCEPT_TYPE_EHR_RX = 32838
CONCEPT_TYPE_EHR_ADMIN = 32818

GENDER_MAP: dict[str, int] = {
    "male": 8507,
    "female": 8532,
}

RACE_OMB_MAP: dict[str, int] = {
    "2106-3": 8527,  # White
    "2054-5": 8516,  # Black or African American
    "2028-9": 8515,  # Asian
    "1002-5": 8657,  # American Indian or Alaska Native
    "2076-8": 8557,  # Native Hawaiian or Other Pacific Islander
}

ETHNICITY_OMB_MAP: dict[str, int] = {
    "2135-2": 38003563,  # Hispanic or Latino
    "2186-5": 38003564,  # Not Hispanic or Latino
}

VISIT_CLASS_MAP: dict[str, int] = {
    "IMP": 9201,
    "AMB": 9202,
    "EMER": 9203,
    "VR": 5083,
    "HH": 581476,
    "SNF": 42898160,
    "HOSPICE": 42898160,
}


def create_spark_session(
    app_name: str = "health-it-pipeline-fhir-to-omop",
    *,
    s3_endpoint_url: str | None = None,
    master: str | None = None,
) -> SparkSession:
    """Create a SparkSession configured for LocalStack S3A or AWS Glue."""
    builder: Any = SparkSession.builder
    builder = builder.appName(app_name)
    if master:
        builder = builder.master(master)

    builder = (
        builder.config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    )

    endpoint = s3_endpoint_url or os.environ.get("S3_ENDPOINT_URL")
    if endpoint:
        access_key = os.environ.get("AWS_ACCESS_KEY_ID", "test")
        secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "test")
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
            .config("spark.hadoop.fs.s3a.access.key", access_key)
            .config("spark.hadoop.fs.s3a.secret.key", secret_key)
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )

    return builder.getOrCreate()


def normalize_s3_path(path: str) -> str:
    """Normalize s3:// URIs to s3a:// for Spark S3A compatibility when S3_ENDPOINT_URL is set."""
    if path.startswith("s3://") and os.environ.get("S3_ENDPOINT_URL"):
        return "s3a://" + path[len("s3://") :]
    return path


def has_path(schema: T.StructType, dotted_path: str) -> bool:
    """Return True if a dotted column/struct path exists in a Spark StructType."""
    current: T.DataType = schema
    for part in dotted_path.split("."):
        if isinstance(current, T.ArrayType):
            current = current.elementType
        if not isinstance(current, T.StructType):
            return False
        field_map = {f.name: f.dataType for f in current.fields}
        if part not in field_map:
            return False
        current = field_map[part]
    return True


def safe_col(df: DataFrame, dotted_path: str, data_type: str | T.DataType = "string") -> Column:
    """Safely reference a possibly-absent column or nested struct field."""
    if has_path(df.schema, dotted_path):
        return F.col(dotted_path).cast(data_type)
    return F.lit(None).cast(data_type)


def safe_array_col(df: DataFrame, dotted_path: str) -> Column | None:
    """Return F.col(dotted_path) if it exists and is an ArrayType, else None."""
    if not has_path(df.schema, dotted_path):
        return None
    current: T.DataType = df.schema
    for part in dotted_path.split("."):
        if isinstance(current, T.ArrayType):
            current = current.elementType
        if not isinstance(current, T.StructType):
            return None
        current = {f.name: f.dataType for f in current.fields}[part]
    if isinstance(current, T.ArrayType):
        return F.col(dotted_path)
    return None


def read_fhir_ndjson(
    spark: SparkSession,
    input_prefix: str,
    resource_type: str,
) -> DataFrame | None:
    """Read `<ResourceType>.ndjson`, dotted, underscored, or HealthLake hyphenated NDJSON files.

    Returns None if absent. Avoids prefix collisions such as `Practitioner*` matching
    `PractitionerRole` or `Medication*` matching `MedicationRequest`/`MedicationAdministration`.
    """
    clean_prefix = input_prefix.rstrip("/")
    if not clean_prefix.startswith(("s3://", "s3a://", "file://")):
        local_dir = Path(clean_prefix)
        exact = local_dir / f"{resource_type}.ndjson"
        seen: set[Path] = set()
        matches: list[Path] = []
        candidates: list[Path] = []
        if exact.exists():
            candidates.append(exact)
        for pattern in (
            f"{resource_type}.*.ndjson",
            f"{resource_type}_*.ndjson",
            f"{resource_type}-*.ndjson",
            f"*/{resource_type}-*.ndjson",
        ):
            candidates.extend(sorted(local_dir.glob(pattern)))
        for p in candidates:
            if p not in seen:
                seen.add(p)
                matches.append(p)
        if not matches:
            return None
        df = spark.read.json([str(p) for p in matches])
        if len(df.columns) == 0:
            return None
        return (
            df.filter(F.col("resourceType") == F.lit(resource_type))
            if "resourceType" in df.columns
            else df
        )

    s3_prefix = normalize_s3_path(clean_prefix)
    candidate_globs = (
        f"{s3_prefix}/{resource_type}.ndjson",
        f"{s3_prefix}/{resource_type}.*.ndjson",
        f"{s3_prefix}/{resource_type}_*.ndjson",
        f"{s3_prefix}/{resource_type}-*.ndjson",
        f"{s3_prefix}/*/{resource_type}-*.ndjson",
    )
    dfs: list[DataFrame] = []
    for pattern in candidate_globs:
        try:
            part = spark.read.json(pattern)
            if len(part.columns) > 0:
                dfs.append(part)
        except AnalysisException:
            continue
    if not dfs:
        return None
    df = dfs[0]
    for extra in dfs[1:]:
        df = df.unionByName(extra, allowMissingColumns=True)
    return (
        df.filter(F.col("resourceType") == F.lit(resource_type))
        if "resourceType" in df.columns
        else df
    )


def assign_surrogate_key(
    df: DataFrame,
    key_cols: list[str],
    id_col: str,
) -> DataFrame:
    """Assign deterministic 32-bit positive INTEGER surrogate keys via sorted row_number()."""
    window = Window.orderBy(*[F.col(c).asc_nulls_last() for c in key_cols])
    return df.withColumn(id_col, F.row_number().over(window).cast("int"))


def extract_direct_ref_id(ref_col: Column, resource_type: str) -> Column:
    """Extract UUID from direct FHIR references like `Patient/<uuid>`."""
    prefix = f"{resource_type}/"
    return F.when(
        ref_col.startswith(prefix),
        F.substring(ref_col, len(prefix) + 1, 256),
    ).otherwise(F.lit(None).cast("string"))


def extract_identifier_ref_value(ref_col: Column) -> Column:
    """Extract identifier value after `|` from conditional FHIR identifier references."""
    return F.when(
        ref_col.contains("|"),
        F.element_at(F.split(ref_col, r"\|"), 2),
    ).otherwise(F.lit(None).cast("string"))


def parse_fhir_timestamp(ts_col: Column) -> Column:
    """Parse ISO-8601 FHIR date/datetime strings into UTC Spark TimestampType."""
    return F.coalesce(
        F.to_timestamp(ts_col),
        F.to_timestamp(ts_col, "yyyy-MM-dd'T'HH:mm:ssXXX"),
        F.to_timestamp(ts_col, "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"),
        F.to_timestamp(ts_col, "yyyy-MM-dd"),
    )


def truncate_zip_safe_harbor(zip_col: Column) -> Column:
    """HIPAA Safe Harbor: retain only the first 3 digits of US ZIP code (NULL if malformed)."""
    digits = F.regexp_replace(F.coalesce(zip_col, F.lit("")), r"[^0-9]", "")
    return F.when(F.length(digits) >= 3, F.substring(digits, 1, 3)).otherwise(
        F.lit(None).cast("string")
    )


def truncate_varchar(col: Column, max_len: int) -> Column:
    """Truncate string column to OMOP DDL max varchar length."""
    return F.when(col.isNotNull(), F.substring(col.cast("string"), 1, max_len)).otherwise(
        F.lit(None).cast("string")
    )


def map_coding_system_to_vocab_id(system_col: Column) -> Column:
    """Map FHIR coding[].system URI to OMOP vocabulary_id."""
    expr: Column = F.lit(None).cast("string")
    for uri, vocab_id in reversed(list(SYSTEM_TO_VOCABULARY.items())):
        expr = F.when(system_col == F.lit(uri), F.lit(vocab_id)).otherwise(expr)
    return expr


def map_dict_int(col: Column, mapping: dict[str, int], default: int = 0) -> Column:
    """Map string codes via a dictionary to integer concept_ids with fallback default."""
    expr: Column = F.lit(default).cast("int")
    for key, val in reversed(list(mapping.items())):
        expr = F.when(F.lower(col) == F.lit(key.lower()), F.lit(val).cast("int")).otherwise(expr)
    return expr


def load_vocab_tables(
    spark: SparkSession,
    vocab_path: str,
) -> tuple[DataFrame, DataFrame]:
    """Load `concept` and `concept_relationship` from Parquet/S3 or Athena TSV directory."""
    clean_path = vocab_path.rstrip("/")
    if not clean_path.startswith(("s3://", "s3a://", "file://")):
        local_dir = Path(clean_path)
        if (local_dir / "CONCEPT.csv").exists():
            concept_df = (
                spark.read.option("sep", "\t")
                .option("header", "true")
                .option("quote", "\b")
                .csv(str(local_dir / "CONCEPT.csv"))
                .select(
                    F.col("concept_id").cast("int").alias("concept_id"),
                    F.col("domain_id").cast("string").alias("domain_id"),
                    F.col("vocabulary_id").cast("string").alias("vocabulary_id"),
                    F.col("standard_concept").cast("string").alias("standard_concept"),
                    F.col("concept_code").cast("string").alias("concept_code"),
                    F.col("invalid_reason").cast("string").alias("invalid_reason"),
                )
            )
            rel_df = (
                spark.read.option("sep", "\t")
                .option("header", "true")
                .option("quote", "\b")
                .csv(str(local_dir / "CONCEPT_RELATIONSHIP.csv"))
                .filter(
                    (F.col("relationship_id") == F.lit("Maps to"))
                    & (F.col("invalid_reason").isNull() | (F.trim(F.col("invalid_reason")) == ""))
                )
                .select(
                    F.col("concept_id_1").cast("int").alias("concept_id_1"),
                    F.col("concept_id_2").cast("int").alias("concept_id_2"),
                )
            )
            return concept_df, rel_df

    base = normalize_s3_path(clean_path)
    concept_df = spark.read.parquet(f"{base}/concept")
    rel_df = spark.read.parquet(f"{base}/concept_relationship")
    return concept_df, rel_df


def build_vocab_lookup(
    concept_df: DataFrame,
    concept_relationship_df: DataFrame,
) -> DataFrame:
    """Build deduplicated (vocabulary_id, concept_code) -> standard concept lookup."""
    is_active_src = F.col("src_invalid_reason").isNull() | (
        F.trim(F.col("src_invalid_reason")) == ""
    )
    is_active_tgt = F.col("invalid_reason").isNull() | (F.trim(F.col("invalid_reason")) == "")

    src = concept_df.select(
        F.col("concept_id").cast("int").alias("source_concept_id"),
        F.col("vocabulary_id").alias("vocabulary_id"),
        F.col("concept_code").alias("concept_code"),
        F.col("standard_concept").alias("src_standard_concept"),
        F.col("domain_id").alias("src_domain_id"),
        F.col("invalid_reason").alias("src_invalid_reason"),
    )

    rel_filtered = concept_relationship_df
    if "relationship_id" in rel_filtered.columns:
        rel_filtered = rel_filtered.filter(F.col("relationship_id") == F.lit("Maps to"))
    if "invalid_reason" in rel_filtered.columns:
        rel_filtered = rel_filtered.filter(
            F.col("invalid_reason").isNull() | (F.trim(F.col("invalid_reason")) == "")
        )
    rel = rel_filtered.select(
        F.col("concept_id_1").cast("int").alias("concept_id_1"),
        F.col("concept_id_2").cast("int").alias("concept_id_2"),
    )

    tgt = concept_df.filter(
        (F.col("standard_concept") == F.lit("S")) & is_active_tgt
    ).select(
        F.col("concept_id").cast("int").alias("target_concept_id"),
        F.col("domain_id").alias("target_domain_id"),
    )

    mapped = (
        src.join(rel, src["source_concept_id"] == rel["concept_id_1"], how="left")
        .join(tgt, rel["concept_id_2"] == tgt["target_concept_id"], how="left")
        .select(
            F.col("vocabulary_id"),
            F.col("concept_code"),
            F.col("source_concept_id"),
            is_active_src.alias("_is_active_src"),
            F.coalesce(
                F.col("target_concept_id"),
                F.when(
                    (F.col("src_standard_concept") == F.lit("S")) & is_active_src,
                    F.col("source_concept_id"),
                ),
                F.lit(CONCEPT_NO_MATCH),
            )
            .cast("int")
            .alias("standard_concept_id"),
            F.coalesce(F.col("target_domain_id"), F.col("src_domain_id")).alias("domain_id"),
        )
    )

    # Deduplicate deterministically: prioritize active source concepts, then valid standard targets
    w = Window.partitionBy("vocabulary_id", "concept_code").orderBy(
        F.when(F.col("_is_active_src"), F.lit(0)).otherwise(F.lit(1)),
        F.when(F.col("standard_concept_id") > 0, F.lit(0)).otherwise(F.lit(1)),
        F.col("standard_concept_id").asc(),
        F.col("source_concept_id").asc(),
    )
    return (
        mapped.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_is_active_src")
    )


def map_source_code_to_standard(
    df: DataFrame,
    vocab_lookup: DataFrame,
    *,
    system_col: str,
    code_col: str,
    standard_col_out: str,
    source_concept_col_out: str,
    domain_col_out: str | None = None,
    default_vocab_id: str | None = None,
) -> DataFrame:
    """Join a DataFrame's (system, code) columns against Athena vocab_lookup.

    Supports ICD10/ICD10CM fallback when FHIR system URI is `http://hl7.org/fhir/sid/icd-10`.
    """
    vocab_col = map_coding_system_to_vocab_id(F.col(system_col))
    if default_vocab_id:
        vocab_col = F.coalesce(vocab_col, F.lit(default_vocab_id))

    working = df.withColumn("_v_vocab_id", vocab_col).withColumn(
        "_v_code", F.col(code_col).cast("string")
    )

    lkp = F.broadcast(
        vocab_lookup.select(
            F.col("vocabulary_id").alias("_lkp_vocab_id"),
            F.col("concept_code").alias("_lkp_code"),
            F.col("source_concept_id").alias("_lkp_src_cid"),
            F.col("standard_concept_id").alias("_lkp_std_cid"),
            F.col("domain_id").alias("_lkp_domain_id"),
        )
    )

    joined = working.join(
        lkp,
        (working["_v_vocab_id"] == lkp["_lkp_vocab_id"])
        & (working["_v_code"] == lkp["_lkp_code"]),
        how="left",
    )

    # Fallback: if system was http://hl7.org/fhir/sid/icd-10 (ICD10) and unmatched, try ICD10CM
    lkp_icd10cm = F.broadcast(
        vocab_lookup.filter(F.col("vocabulary_id") == F.lit("ICD10CM")).select(
            F.col("concept_code").alias("_icd10cm_code"),
            F.col("source_concept_id").alias("_icd10cm_src_cid"),
            F.col("standard_concept_id").alias("_icd10cm_std_cid"),
            F.col("domain_id").alias("_icd10cm_domain_id"),
        )
    )

    joined = joined.join(
        lkp_icd10cm,
        (joined["_lkp_src_cid"].isNull())
        & (joined["_v_vocab_id"] == F.lit("ICD10"))
        & (joined["_v_code"] == lkp_icd10cm["_icd10cm_code"]),
        how="left",
    )

    joined = joined.withColumn(
        standard_col_out,
        F.coalesce(
            F.col("_lkp_std_cid"),
            F.col("_icd10cm_std_cid"),
            F.lit(CONCEPT_NO_MATCH),
        ).cast("int"),
    ).withColumn(
        source_concept_col_out,
        F.coalesce(
            F.col("_lkp_src_cid"),
            F.col("_icd10cm_src_cid"),
            F.lit(CONCEPT_NO_MATCH),
        ).cast("int"),
    )

    if domain_col_out:
        joined = joined.withColumn(
            domain_col_out,
            F.coalesce(F.col("_lkp_domain_id"), F.col("_icd10cm_domain_id")),
        )

    return joined.drop(
        "_v_vocab_id",
        "_v_code",
        "_lkp_vocab_id",
        "_lkp_code",
        "_lkp_src_cid",
        "_lkp_std_cid",
        "_lkp_domain_id",
        "_icd10cm_code",
        "_icd10cm_src_cid",
        "_icd10cm_std_cid",
        "_icd10cm_domain_id",
    )
