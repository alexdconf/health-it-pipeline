"""Visits mapper: Encounter -> cdm.visit_occurrence & 1:1 mirror cdm.visit_detail."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from health_it_pipeline.etl.common import (
    CONCEPT_NO_MATCH,
    CONCEPT_TYPE_EHR,
    VISIT_CLASS_MAP,
    assign_surrogate_key,
    extract_direct_ref_id,
    extract_identifier_ref_value,
    has_path,
    map_dict_int,
    parse_fhir_timestamp,
    safe_array_col,
    safe_col,
    truncate_varchar,
)

VISIT_OCCURRENCE_SCHEMA = T.StructType(
    [
        T.StructField("visit_occurrence_id", T.IntegerType(), False),
        T.StructField("person_id", T.IntegerType(), False),
        T.StructField("visit_concept_id", T.IntegerType(), False),
        T.StructField("visit_start_date", T.DateType(), False),
        T.StructField("visit_start_datetime", T.TimestampType(), True),
        T.StructField("visit_end_date", T.DateType(), False),
        T.StructField("visit_end_datetime", T.TimestampType(), True),
        T.StructField("visit_type_concept_id", T.IntegerType(), False),
        T.StructField("provider_id", T.IntegerType(), True),
        T.StructField("care_site_id", T.IntegerType(), True),
        T.StructField("visit_source_value", T.StringType(), True),
        T.StructField("visit_source_concept_id", T.IntegerType(), True),
        T.StructField("admitted_from_concept_id", T.IntegerType(), True),
        T.StructField("admitted_from_source_value", T.StringType(), True),
        T.StructField("discharged_to_concept_id", T.IntegerType(), True),
        T.StructField("discharged_to_source_value", T.StringType(), True),
        T.StructField("preceding_visit_occurrence_id", T.IntegerType(), True),
    ]
)

VISIT_DETAIL_SCHEMA = T.StructType(
    [
        T.StructField("visit_detail_id", T.IntegerType(), False),
        T.StructField("person_id", T.IntegerType(), False),
        T.StructField("visit_detail_concept_id", T.IntegerType(), False),
        T.StructField("visit_detail_start_date", T.DateType(), False),
        T.StructField("visit_detail_start_datetime", T.TimestampType(), True),
        T.StructField("visit_detail_end_date", T.DateType(), False),
        T.StructField("visit_detail_end_datetime", T.TimestampType(), True),
        T.StructField("visit_detail_type_concept_id", T.IntegerType(), False),
        T.StructField("provider_id", T.IntegerType(), True),
        T.StructField("care_site_id", T.IntegerType(), True),
        T.StructField("visit_detail_source_value", T.StringType(), True),
        T.StructField("visit_detail_source_concept_id", T.IntegerType(), True),
        T.StructField("admitted_from_concept_id", T.IntegerType(), True),
        T.StructField("admitted_from_source_value", T.StringType(), True),
        T.StructField("discharged_to_source_value", T.StringType(), True),
        T.StructField("discharged_to_concept_id", T.IntegerType(), True),
        T.StructField("preceding_visit_detail_id", T.IntegerType(), True),
        T.StructField("parent_visit_detail_id", T.IntegerType(), True),
        T.StructField("visit_occurrence_id", T.IntegerType(), False),
    ]
)

VISIT_LOOKUP_SCHEMA = T.StructType(
    [
        T.StructField("fhir_encounter_id", T.StringType(), False),
        T.StructField("visit_occurrence_id", T.IntegerType(), False),
    ]
)


@dataclass(frozen=True)
class VisitsResult:
    visit_occurrence: DataFrame
    visit_detail: DataFrame
    visit_lookup: DataFrame  # (fhir_encounter_id, visit_occurrence_id)


def build_visits(
    spark: SparkSession,
    encounters_df: DataFrame | None,
    person_id_map_df: DataFrame,
    provider_lookup_df: DataFrame,
    org_lookup_df: DataFrame,
) -> VisitsResult:
    """Build `cdm.visit_occurrence`, 1:1 `cdm.visit_detail`, and `visit_lookup`."""
    if encounters_df is None:
        return VisitsResult(
            visit_occurrence=spark.createDataFrame([], schema=VISIT_OCCURRENCE_SCHEMA),
            visit_detail=spark.createDataFrame([], schema=VISIT_DETAIL_SCHEMA),
            visit_lookup=spark.createDataFrame([], schema=VISIT_LOOKUP_SCHEMA),
        )

    enc = encounters_df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])
    pat_ref = extract_direct_ref_id(safe_col(enc, "subject.reference"), "Patient")

    # Provider ref: participant[0].individual.reference (NPI conditional ref or Practitioner/<id>)
    if safe_array_col(enc, "participant") is not None and has_path(
        enc.schema, "participant.individual.reference"
    ):
        part_ref = F.element_at(F.col("participant"), 1)["individual"]["reference"].cast("string")
        prov_key = F.coalesce(
            extract_identifier_ref_value(part_ref),
            extract_direct_ref_id(part_ref, "Practitioner"),
        )
    else:
        prov_key = F.lit(None).cast("string")

    # Organization reference: serviceProvider.reference
    sp_ref = safe_col(enc, "serviceProvider.reference")
    org_key = F.coalesce(
        extract_direct_ref_id(sp_ref, "Organization"),
        extract_identifier_ref_value(sp_ref),
    )

    # Encounter class & type code
    class_code = safe_col(enc, "class.code")
    if safe_array_col(enc, "type") is not None and has_path(enc.schema, "type.coding.code"):
        type_code = F.element_at(F.element_at(F.col("type"), 1)["coding"], 1)["code"].cast("string")
    else:
        type_code = F.lit(None).cast("string")

    start_ts = parse_fhir_timestamp(safe_col(enc, "period.start"))
    end_ts = F.coalesce(parse_fhir_timestamp(safe_col(enc, "period.end")), start_ts)

    prepped = (
        enc.withColumn("_fhir_patient_id", pat_ref)
        .withColumn("_prov_key", prov_key)
        .withColumn("_org_key", org_key)
        .withColumn("_class_code", class_code)
        .withColumn("_visit_src", F.coalesce(F.concat_ws(":", class_code, type_code), class_code))
        .withColumn("_start_ts", start_ts)
        .withColumn("_end_ts", F.when(end_ts < start_ts, start_ts).otherwise(end_ts))
        .filter(F.col("_start_ts").isNotNull())
    )

    p_map = person_id_map_df.select("person_id", "fhir_patient_id")
    joined = (
        prepped.join(p_map, prepped["_fhir_patient_id"] == p_map["fhir_patient_id"], how="inner")
        .join(
            F.broadcast(provider_lookup_df),
            prepped["_prov_key"] == provider_lookup_df["provider_ref_key"],
            how="left",
        )
        .join(
            F.broadcast(org_lookup_df),
            prepped["_org_key"] == org_lookup_df["org_ref_key"],
            how="left",
        )
    )

    keyed = assign_surrogate_key(joined, ["id"], "visit_occurrence_id")

    visit_occurrence_df = keyed.select(
        F.col("visit_occurrence_id").cast("int"),
        F.col("person_id").cast("int"),
        map_dict_int(F.col("_class_code"), VISIT_CLASS_MAP, CONCEPT_NO_MATCH).alias(
            "visit_concept_id"
        ),
        F.to_date(F.col("_start_ts")).alias("visit_start_date"),
        F.col("_start_ts").alias("visit_start_datetime"),
        F.to_date(F.col("_end_ts")).alias("visit_end_date"),
        F.col("_end_ts").alias("visit_end_datetime"),
        F.lit(CONCEPT_TYPE_EHR).cast("int").alias("visit_type_concept_id"),
        F.col("provider_id").cast("int"),
        F.col("care_site_id").cast("int"),
        truncate_varchar(F.col("_visit_src"), 50).alias("visit_source_value"),
        F.lit(CONCEPT_NO_MATCH).cast("int").alias("visit_source_concept_id"),
        F.lit(None).cast("int").alias("admitted_from_concept_id"),
        F.lit(None).cast("string").alias("admitted_from_source_value"),
        F.lit(None).cast("int").alias("discharged_to_concept_id"),
        F.lit(None).cast("string").alias("discharged_to_source_value"),
        F.lit(None).cast("int").alias("preceding_visit_occurrence_id"),
    )

    visit_detail_df = visit_occurrence_df.select(
        F.col("visit_occurrence_id").alias("visit_detail_id"),
        F.col("person_id"),
        F.col("visit_concept_id").alias("visit_detail_concept_id"),
        F.col("visit_start_date").alias("visit_detail_start_date"),
        F.col("visit_start_datetime").alias("visit_detail_start_datetime"),
        F.col("visit_end_date").alias("visit_detail_end_date"),
        F.col("visit_end_datetime").alias("visit_detail_end_datetime"),
        F.col("visit_type_concept_id").alias("visit_detail_type_concept_id"),
        F.col("provider_id"),
        F.col("care_site_id"),
        F.col("visit_source_value").alias("visit_detail_source_value"),
        F.col("visit_source_concept_id").alias("visit_detail_source_concept_id"),
        F.col("admitted_from_concept_id"),
        F.col("admitted_from_source_value"),
        F.col("discharged_to_source_value"),
        F.col("discharged_to_concept_id"),
        F.lit(None).cast("int").alias("preceding_visit_detail_id"),
        F.lit(None).cast("int").alias("parent_visit_detail_id"),
        F.col("visit_occurrence_id"),
    )

    visit_lookup_df = keyed.select(
        F.col("id").cast("string").alias("fhir_encounter_id"),
        F.col("visit_occurrence_id").cast("int"),
    )

    return VisitsResult(
        visit_occurrence=visit_occurrence_df,
        visit_detail=visit_detail_df,
        visit_lookup=visit_lookup_df,
    )
