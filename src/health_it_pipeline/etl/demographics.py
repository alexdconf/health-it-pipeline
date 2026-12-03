"""Demographics & Health System mappers: location, care_site, person, person_id_map, death.

HIPAA Safe Harbor de-identification is always enforced:
  - Direct structured PHI (`Patient.name`, SSN/MRN identifiers, phone/telecom, street `address_1`,
    geolocation lat/lon) is dropped.
  - `location.zip` is truncated to 3 digits.
  - `person.person_source_value` is always NULL; `person_id <-> FHIR Patient.id` is isolated
    exclusively in `etl_crosswalk.person_id_map`.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from health_it_pipeline.etl.common import (
    CONCEPT_NO_MATCH,
    CONCEPT_TYPE_EHR,
    ETHNICITY_OMB_MAP,
    GENDER_MAP,
    RACE_OMB_MAP,
    assign_surrogate_key,
    has_path,
    map_dict_int,
    parse_fhir_timestamp,
    safe_array_col,
    safe_col,
    truncate_varchar,
    truncate_zip_safe_harbor,
)

US_CORE_RACE_URL = "http://hl7.org/fhir/us/core/StructureDefinition/us-core-race"
US_CORE_ETHNICITY_URL = "http://hl7.org/fhir/us/core/StructureDefinition/us-core-ethnicity"

LOCATION_SCHEMA = T.StructType(
    [
        T.StructField("location_id", T.IntegerType(), False),
        T.StructField("address_1", T.StringType(), True),
        T.StructField("address_2", T.StringType(), True),
        T.StructField("city", T.StringType(), True),
        T.StructField("state", T.StringType(), True),
        T.StructField("zip", T.StringType(), True),
        T.StructField("county", T.StringType(), True),
        T.StructField("location_source_value", T.StringType(), True),
        T.StructField("country_concept_id", T.IntegerType(), True),
        T.StructField("country_source_value", T.StringType(), True),
        T.StructField("latitude", T.DoubleType(), True),
        T.StructField("longitude", T.DoubleType(), True),
    ]
)

CARE_SITE_SCHEMA = T.StructType(
    [
        T.StructField("care_site_id", T.IntegerType(), False),
        T.StructField("care_site_name", T.StringType(), True),
        T.StructField("place_of_service_concept_id", T.IntegerType(), True),
        T.StructField("location_id", T.IntegerType(), True),
        T.StructField("care_site_source_value", T.StringType(), True),
        T.StructField("place_of_service_source_value", T.StringType(), True),
    ]
)

PERSON_SCHEMA = T.StructType(
    [
        T.StructField("person_id", T.IntegerType(), False),
        T.StructField("gender_concept_id", T.IntegerType(), False),
        T.StructField("year_of_birth", T.IntegerType(), False),
        T.StructField("month_of_birth", T.IntegerType(), True),
        T.StructField("day_of_birth", T.IntegerType(), True),
        T.StructField("birth_datetime", T.TimestampType(), True),
        T.StructField("race_concept_id", T.IntegerType(), False),
        T.StructField("ethnicity_concept_id", T.IntegerType(), False),
        T.StructField("location_id", T.IntegerType(), True),
        T.StructField("provider_id", T.IntegerType(), True),
        T.StructField("care_site_id", T.IntegerType(), True),
        T.StructField("person_source_value", T.StringType(), True),
        T.StructField("gender_source_value", T.StringType(), True),
        T.StructField("gender_source_concept_id", T.IntegerType(), True),
        T.StructField("race_source_value", T.StringType(), True),
        T.StructField("race_source_concept_id", T.IntegerType(), True),
        T.StructField("ethnicity_source_value", T.StringType(), True),
        T.StructField("ethnicity_source_concept_id", T.IntegerType(), True),
    ]
)

PERSON_ID_MAP_SCHEMA = T.StructType(
    [
        T.StructField("person_id", T.IntegerType(), False),
        T.StructField("fhir_patient_id", T.StringType(), False),
        T.StructField("loaded_at", T.TimestampType(), False),
    ]
)

DEATH_SCHEMA = T.StructType(
    [
        T.StructField("person_id", T.IntegerType(), False),
        T.StructField("death_date", T.DateType(), False),
        T.StructField("death_datetime", T.TimestampType(), True),
        T.StructField("death_type_concept_id", T.IntegerType(), True),
        T.StructField("cause_concept_id", T.IntegerType(), True),
        T.StructField("cause_source_value", T.StringType(), True),
        T.StructField("cause_source_concept_id", T.IntegerType(), True),
    ]
)


@dataclass(frozen=True)
class DemographicsResult:
    location: DataFrame
    care_site: DataFrame
    person: DataFrame
    person_id_map: DataFrame
    death: DataFrame
    org_lookup: DataFrame  # (org_ref_key, care_site_id)


def _extract_safe_harbor_address(df: DataFrame | None, spark: SparkSession) -> DataFrame:
    """Extract Safe Harbor address tuples (city, state, zip3, county, country) from address[0]."""
    addr_schema = T.StructType(
        [
            T.StructField("city", T.StringType(), True),
            T.StructField("state", T.StringType(), True),
            T.StructField("zip", T.StringType(), True),
            T.StructField("county", T.StringType(), True),
            T.StructField("country_source_value", T.StringType(), True),
        ]
    )
    if df is None or safe_array_col(df, "address") is None:
        return spark.createDataFrame([], schema=addr_schema)

    first_addr = df.select(F.col("address").getItem(0).alias("_addr")).filter(
        F.col("_addr").isNotNull()
    )
    return first_addr.select(
        truncate_varchar(safe_col(first_addr, "_addr.city"), 50).alias("city"),
        truncate_varchar(safe_col(first_addr, "_addr.state"), 2).alias("state"),
        truncate_zip_safe_harbor(safe_col(first_addr, "_addr.postalCode")).alias("zip"),
        truncate_varchar(safe_col(first_addr, "_addr.district"), 20).alias("county"),
        truncate_varchar(safe_col(first_addr, "_addr.country"), 80).alias("country_source_value"),
    ).filter(
        F.col("city").isNotNull() | F.col("state").isNotNull() | F.col("zip").isNotNull()
    )


def _extract_us_core_extension(
    df: DataFrame,
    ext_url: str,
    code_col: str,
    text_col: str,
) -> DataFrame:
    """Extract US Core Race/Ethnicity ombCategory code and text from Patient.extension[]."""
    if safe_array_col(df, "extension") is None or not has_path(df.schema, "extension.extension"):
        return df.withColumn(code_col, F.lit(None).cast("string")).withColumn(
            text_col, F.lit(None).cast("string")
        )

    matched_ext = F.element_at(
        F.filter(F.col("extension"), lambda e: e["url"] == F.lit(ext_url)),
        1,
    )
    sub_exts = matched_ext["extension"]

    omb_sub = F.element_at(
        F.filter(sub_exts, lambda s: s["url"] == F.lit("ombCategory")),
        1,
    )
    text_sub = F.element_at(
        F.filter(sub_exts, lambda s: s["url"] == F.lit("text")),
        1,
    )

    out = df
    if has_path(df.schema, "extension.extension.valueCoding.code"):
        out = out.withColumn(code_col, omb_sub["valueCoding"]["code"].cast("string"))
    else:
        out = out.withColumn(code_col, F.lit(None).cast("string"))

    if has_path(df.schema, "extension.extension.valueString"):
        out = out.withColumn(text_col, text_sub["valueString"].cast("string"))
    else:
        out = out.withColumn(text_col, F.lit(None).cast("string"))
    return out


def build_demographics(
    spark: SparkSession,
    patients_df: DataFrame | None,
    organizations_df: DataFrame | None,
) -> DemographicsResult:
    """Build Safe Harbor `location`, `care_site`, `person`, `person_id_map`, and `death`."""
    # 1. Location (deduplicated Safe Harbor city/state/3-digit ZIP)
    pat_addrs = _extract_safe_harbor_address(patients_df, spark)
    org_addrs = _extract_safe_harbor_address(organizations_df, spark)
    distinct_addrs = pat_addrs.unionByName(org_addrs).dropDuplicates(["city", "state", "zip"])

    loc_keyed = assign_surrogate_key(distinct_addrs, ["state", "city", "zip"], "location_id")
    location_df = loc_keyed.select(
        F.col("location_id").cast("int"),
        F.lit(None).cast("string").alias("address_1"),
        F.lit(None).cast("string").alias("address_2"),
        F.col("city"),
        F.col("state"),
        F.col("zip"),
        F.col("county"),
        truncate_varchar(
            F.concat_ws("|", F.col("city"), F.col("state"), F.col("zip")), 50
        ).alias("location_source_value"),
        F.lit(None).cast("int").alias("country_concept_id"),
        F.col("country_source_value"),
        F.lit(None).cast("double").alias("latitude"),
        F.lit(None).cast("double").alias("longitude"),
    )

    loc_join = location_df.select(
        F.col("location_id").alias("_loc_id"),
        F.col("city").alias("_loc_city"),
        F.col("state").alias("_loc_state"),
        F.col("zip").alias("_loc_zip"),
    )

    # 2. Care Site (Organization)
    org_lookup_schema = T.StructType(
        [
            T.StructField("org_ref_key", T.StringType(), False),
            T.StructField("care_site_id", T.IntegerType(), False),
        ]
    )
    if organizations_df is None:
        care_site_df = spark.createDataFrame([], schema=CARE_SITE_SCHEMA)
        org_lookup_df = spark.createDataFrame([], schema=org_lookup_schema)
    else:
        org_base = organizations_df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])
        org_with_addr = org_base.withColumn(
            "_org_addr",
            F.col("address").getItem(0)
            if safe_array_col(org_base, "address") is not None
            else F.lit(None),
        )
        org_with_addr = (
            org_with_addr.withColumn(
                "_city", truncate_varchar(safe_col(org_with_addr, "_org_addr.city"), 50)
            )
            .withColumn(
                "_state", truncate_varchar(safe_col(org_with_addr, "_org_addr.state"), 2)
            )
            .withColumn(
                "_zip",
                truncate_zip_safe_harbor(safe_col(org_with_addr, "_org_addr.postalCode")),
            )
        )
        org_keyed = assign_surrogate_key(org_with_addr, ["id"], "care_site_id")
        org_joined = org_keyed.join(
            F.broadcast(loc_join),
            (org_keyed["_city"].eqNullSafe(loc_join["_loc_city"]))
            & (org_keyed["_state"].eqNullSafe(loc_join["_loc_state"]))
            & (org_keyed["_zip"].eqNullSafe(loc_join["_loc_zip"])),
            how="left",
        )
        care_site_df = org_joined.select(
            F.col("care_site_id").cast("int"),
            truncate_varchar(safe_col(org_joined, "name"), 255).alias("care_site_name"),
            F.lit(None).cast("int").alias("place_of_service_concept_id"),
            F.col("_loc_id").cast("int").alias("location_id"),
            truncate_varchar(F.col("id"), 50).alias("care_site_source_value"),
            F.lit(None).cast("string").alias("place_of_service_source_value"),
        )

        # Map both Organization.id and Organization.identifier[].value -> care_site_id
        by_id = org_keyed.select(
            F.col("id").cast("string").alias("org_ref_key"),
            F.col("care_site_id").cast("int").alias("care_site_id"),
        )
        if safe_array_col(org_keyed, "identifier") is not None and has_path(
            org_keyed.schema, "identifier.value"
        ):
            by_ident = (
                org_keyed.select(
                    F.explode_outer(F.col("identifier")).alias("_ident"),
                    F.col("care_site_id").cast("int").alias("care_site_id"),
                )
                .select(
                    F.col("_ident.value").cast("string").alias("org_ref_key"),
                    F.col("care_site_id"),
                )
                .filter(F.col("org_ref_key").isNotNull())
            )
            org_lookup_df = by_id.unionByName(by_ident).dropDuplicates(["org_ref_key"])
        else:
            org_lookup_df = by_id.dropDuplicates(["org_ref_key"])

    # 3. Person, isolated Safe Harbor crosswalk `person_id_map`, and Death
    if patients_df is None:
        person_df = spark.createDataFrame([], schema=PERSON_SCHEMA)
        person_id_map_df = spark.createDataFrame([], schema=PERSON_ID_MAP_SCHEMA)
        death_df = spark.createDataFrame([], schema=DEATH_SCHEMA)
        return DemographicsResult(
            location=location_df,
            care_site=care_site_df,
            person=person_df,
            person_id_map=person_id_map_df,
            death=death_df,
            org_lookup=org_lookup_df,
        )

    pat_base = patients_df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])
    pat_ext = _extract_us_core_extension(pat_base, US_CORE_RACE_URL, "_race_code", "_race_text")
    pat_ext = _extract_us_core_extension(
        pat_ext, US_CORE_ETHNICITY_URL, "_eth_code", "_eth_text"
    )
    pat_addr = pat_ext.withColumn(
        "_pat_addr",
        F.col("address").getItem(0)
        if safe_array_col(pat_ext, "address") is not None
        else F.lit(None),
    )
    pat_addr = (
        pat_addr.withColumn(
            "_city", truncate_varchar(safe_col(pat_addr, "_pat_addr.city"), 50)
        )
        .withColumn("_state", truncate_varchar(safe_col(pat_addr, "_pat_addr.state"), 2))
        .withColumn(
            "_zip",
            truncate_zip_safe_harbor(safe_col(pat_addr, "_pat_addr.postalCode")),
        )
    )

    pat_keyed = assign_surrogate_key(pat_addr, ["id"], "person_id")
    pat_joined = pat_keyed.join(
        F.broadcast(loc_join),
        (pat_keyed["_city"].eqNullSafe(loc_join["_loc_city"]))
        & (pat_keyed["_state"].eqNullSafe(loc_join["_loc_state"]))
        & (pat_keyed["_zip"].eqNullSafe(loc_join["_loc_zip"])),
        how="left",
    )

    birth_date_col = F.to_date(safe_col(pat_joined, "birthDate"))
    birth_ts_col = parse_fhir_timestamp(safe_col(pat_joined, "birthDate"))
    gender_col = safe_col(pat_joined, "gender")

    person_df = pat_joined.select(
        F.col("person_id").cast("int"),
        map_dict_int(gender_col, GENDER_MAP, CONCEPT_NO_MATCH).alias("gender_concept_id"),
        F.coalesce(F.year(birth_date_col), F.lit(1900)).cast("int").alias("year_of_birth"),
        F.month(birth_date_col).cast("int").alias("month_of_birth"),
        F.dayofmonth(birth_date_col).cast("int").alias("day_of_birth"),
        birth_ts_col.alias("birth_datetime"),
        map_dict_int(F.col("_race_code"), RACE_OMB_MAP, CONCEPT_NO_MATCH).alias("race_concept_id"),
        map_dict_int(F.col("_eth_code"), ETHNICITY_OMB_MAP, CONCEPT_NO_MATCH).alias(
            "ethnicity_concept_id"
        ),
        F.col("_loc_id").cast("int").alias("location_id"),
        F.lit(None).cast("int").alias("provider_id"),
        F.lit(None).cast("int").alias("care_site_id"),
        # HIPAA Safe Harbor: never store FHIR Patient.id in cdm.person.person_source_value
        F.lit(None).cast("string").alias("person_source_value"),
        truncate_varchar(gender_col, 50).alias("gender_source_value"),
        F.lit(CONCEPT_NO_MATCH).cast("int").alias("gender_source_concept_id"),
        truncate_varchar(F.col("_race_text"), 50).alias("race_source_value"),
        F.lit(CONCEPT_NO_MATCH).cast("int").alias("race_source_concept_id"),
        truncate_varchar(F.col("_eth_text"), 50).alias("ethnicity_source_value"),
        F.lit(CONCEPT_NO_MATCH).cast("int").alias("ethnicity_source_concept_id"),
    )

    person_id_map_df = pat_keyed.select(
        F.col("person_id").cast("int"),
        truncate_varchar(F.col("id"), 64).alias("fhir_patient_id"),
        F.current_timestamp().alias("loaded_at"),
    )

    deceased_ts = parse_fhir_timestamp(safe_col(pat_keyed, "deceasedDateTime"))
    death_df = (
        pat_keyed.withColumn("_death_ts", deceased_ts)
        .filter(F.col("_death_ts").isNotNull())
        .select(
            F.col("person_id").cast("int"),
            F.to_date(F.col("_death_ts")).alias("death_date"),
            F.col("_death_ts").alias("death_datetime"),
            F.lit(CONCEPT_TYPE_EHR).cast("int").alias("death_type_concept_id"),
            F.lit(None).cast("int").alias("cause_concept_id"),
            F.lit(None).cast("string").alias("cause_source_value"),
            F.lit(None).cast("int").alias("cause_source_concept_id"),
        )
    )

    return DemographicsResult(
        location=location_df,
        care_site=care_site_df,
        person=person_df,
        person_id_map=person_id_map_df,
        death=death_df,
        org_lookup=org_lookup_df,
    )
