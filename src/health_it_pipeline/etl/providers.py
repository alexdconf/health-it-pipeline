"""Provider mapper: Practitioner + PractitionerRole (joined on 10-digit NPI) -> cdm.provider."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from health_it_pipeline.etl.common import (
    CONCEPT_NO_MATCH,
    GENDER_MAP,
    assign_surrogate_key,
    extract_direct_ref_id,
    extract_identifier_ref_value,
    has_path,
    map_dict_int,
    map_source_code_to_standard,
    safe_array_col,
    safe_col,
    truncate_varchar,
)

US_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"

PROVIDER_SCHEMA = T.StructType(
    [
        T.StructField("provider_id", T.IntegerType(), False),
        T.StructField("provider_name", T.StringType(), True),
        T.StructField("npi", T.StringType(), True),
        T.StructField("dea", T.StringType(), True),
        T.StructField("specialty_concept_id", T.IntegerType(), True),
        T.StructField("care_site_id", T.IntegerType(), True),
        T.StructField("year_of_birth", T.IntegerType(), True),
        T.StructField("gender_concept_id", T.IntegerType(), True),
        T.StructField("provider_source_value", T.StringType(), True),
        T.StructField("specialty_source_value", T.StringType(), True),
        T.StructField("specialty_source_concept_id", T.IntegerType(), True),
        T.StructField("gender_source_value", T.StringType(), True),
        T.StructField("gender_source_concept_id", T.IntegerType(), True),
    ]
)

PROVIDER_LOOKUP_SCHEMA = T.StructType(
    [
        T.StructField("provider_ref_key", T.StringType(), False),
        T.StructField("provider_id", T.IntegerType(), False),
    ]
)


@dataclass(frozen=True)
class ProvidersResult:
    provider: DataFrame
    provider_lookup: DataFrame  # (provider_ref_key [NPI or Practitioner.id], provider_id)


def build_providers(
    spark: SparkSession,
    practitioners_df: DataFrame | None,
    practitioner_roles_df: DataFrame | None,
    org_lookup_df: DataFrame,
    vocab_lookup_df: DataFrame,
) -> ProvidersResult:
    """Build `cdm.provider` and a lookup mapping NPI / Practitioner.id -> `provider_id`."""
    if practitioners_df is None:
        return ProvidersResult(
            provider=spark.createDataFrame([], schema=PROVIDER_SCHEMA),
            provider_lookup=spark.createDataFrame([], schema=PROVIDER_LOOKUP_SCHEMA),
        )

    prac = practitioners_df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])

    # Extract 10-digit US NPI from Practitioner.identifier[]
    if safe_array_col(prac, "identifier") is not None and has_path(prac.schema, "identifier.value"):
        npi_matches = F.filter(
            F.col("identifier"),
            lambda ident: ident["system"] == F.lit(US_NPI_SYSTEM),
        )
        npi_col = F.coalesce(
            F.element_at(npi_matches, 1)["value"],
            F.element_at(F.col("identifier"), 1)["value"],
        ).cast("string")
    else:
        npi_col = F.lit(None).cast("string")

    # Format provider_name from name[0] (prefix + given + family)
    if safe_array_col(prac, "name") is not None:
        prac = prac.withColumn("_name0", F.col("name").getItem(0))
        prefix_col = (
            F.element_at(F.col("_name0.prefix"), 1)
            if has_path(prac.schema, "_name0.prefix")
            else F.lit(None).cast("string")
        )
        given_col = (
            F.element_at(F.col("_name0.given"), 1)
            if has_path(prac.schema, "_name0.given")
            else F.lit(None).cast("string")
        )
        family_col = safe_col(prac, "_name0.family")
        provider_name_col = F.trim(F.concat_ws(" ", prefix_col, given_col, family_col))
    else:
        provider_name_col = F.lit(None).cast("string")

    prac_prepped = assign_surrogate_key(
        prac.withColumn("_npi", npi_col).withColumn("_provider_name", provider_name_col),
        ["id"],
        "provider_id",
    )

    # Extract specialty + organization reference from PractitionerRole keyed by NPI
    if practitioner_roles_df is not None:
        role = practitioner_roles_df
        role_npi = F.coalesce(
            safe_col(role, "practitioner.identifier.value"),
            extract_identifier_ref_value(safe_col(role, "practitioner.reference")),
        )
        role_org_key = F.coalesce(
            safe_col(role, "organization.identifier.value"),
            extract_direct_ref_id(safe_col(role, "organization.reference"), "Organization"),
            extract_identifier_ref_value(safe_col(role, "organization.reference")),
        )

        # Specialty code from specialty[0].coding[0] fallback code[0].coding[0]
        spec_code = F.lit(None).cast("string")
        spec_sys = F.lit(None).cast("string")
        if safe_array_col(role, "specialty") is not None and has_path(
            role.schema, "specialty.coding.code"
        ):
            spec_code = F.element_at(F.element_at(F.col("specialty"), 1)["coding"], 1)["code"]
            if has_path(role.schema, "specialty.coding.system"):
                spec_sys = F.element_at(F.element_at(F.col("specialty"), 1)["coding"], 1)["system"]
        if safe_array_col(role, "code") is not None and has_path(role.schema, "code.coding.code"):
            fallback_code = F.element_at(F.element_at(F.col("code"), 1)["coding"], 1)["code"]
            spec_code = F.coalesce(spec_code, fallback_code)
            if has_path(role.schema, "code.coding.system"):
                fallback_sys = F.element_at(F.element_at(F.col("code"), 1)["coding"], 1)["system"]
                spec_sys = F.coalesce(spec_sys, fallback_sys)

        roles_norm = (
            role.select(
                role_npi.alias("_role_npi"),
                role_org_key.alias("_role_org_key"),
                spec_code.cast("string").alias("_spec_code"),
                F.coalesce(spec_sys.cast("string"), F.lit(NUCC_SYSTEM)).alias("_spec_sys"),
            )
            .filter(F.col("_role_npi").isNotNull())
        )
        w = Window.partitionBy("_role_npi").orderBy(
            F.col("_spec_code").asc_nulls_last(),
            F.col("_role_org_key").asc_nulls_last(),
        )
        roles_dedup = roles_norm.withColumn("_rn", F.row_number().over(w)).filter(
            F.col("_rn") == 1
        ).drop("_rn")

        joined = prac_prepped.join(
            roles_dedup, prac_prepped["_npi"] == roles_dedup["_role_npi"], how="left"
        )
    else:
        joined = (
            prac_prepped.withColumn("_role_org_key", F.lit(None).cast("string"))
            .withColumn("_spec_code", F.lit(None).cast("string"))
            .withColumn("_spec_sys", F.lit(NUCC_SYSTEM))
        )

    joined = joined.join(
        F.broadcast(org_lookup_df),
        joined["_role_org_key"] == org_lookup_df["org_ref_key"],
        how="left",
    )

    joined = map_source_code_to_standard(
        joined,
        vocab_lookup_df,
        system_col="_spec_sys",
        code_col="_spec_code",
        standard_col_out="_spec_concept_id",
        source_concept_col_out="_spec_source_concept_id",
        default_vocab_id="NUCC",
    )

    gender_col = safe_col(joined, "gender")
    provider_df = joined.select(
        F.col("provider_id").cast("int"),
        truncate_varchar(F.col("_provider_name"), 255).alias("provider_name"),
        truncate_varchar(F.col("_npi"), 20).alias("npi"),
        F.lit(None).cast("string").alias("dea"),
        F.col("_spec_concept_id").cast("int").alias("specialty_concept_id"),
        F.col("care_site_id").cast("int").alias("care_site_id"),
        F.lit(None).cast("int").alias("year_of_birth"),
        map_dict_int(gender_col, GENDER_MAP, CONCEPT_NO_MATCH).alias("gender_concept_id"),
        truncate_varchar(F.col("id"), 50).alias("provider_source_value"),
        truncate_varchar(F.col("_spec_code"), 50).alias("specialty_source_value"),
        F.col("_spec_source_concept_id").cast("int").alias("specialty_source_concept_id"),
        truncate_varchar(gender_col, 50).alias("gender_source_value"),
        F.lit(CONCEPT_NO_MATCH).cast("int").alias("gender_source_concept_id"),
    )

    by_id = prac_prepped.select(
        F.col("id").cast("string").alias("provider_ref_key"),
        F.col("provider_id").cast("int"),
    )
    by_npi = prac_prepped.filter(F.col("_npi").isNotNull()).select(
        F.col("_npi").cast("string").alias("provider_ref_key"),
        F.col("provider_id").cast("int"),
    )
    provider_lookup_df = by_id.unionByName(by_npi).dropDuplicates(["provider_ref_key"])

    return ProvidersResult(provider=provider_df, provider_lookup=provider_lookup_df)
