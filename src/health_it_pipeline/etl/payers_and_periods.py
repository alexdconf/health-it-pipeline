"""Payer plan period (ExplanationOfBenefit contained Coverage) and derived observation_period."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from health_it_pipeline.etl.common import (
    CONCEPT_NO_MATCH,
    CONCEPT_TYPE_EHR,
    assign_surrogate_key,
    extract_direct_ref_id,
    has_path,
    parse_fhir_timestamp,
    safe_array_col,
    safe_col,
    truncate_varchar,
)

PAYER_PLAN_PERIOD_SCHEMA = T.StructType(
    [
        T.StructField("payer_plan_period_id", T.IntegerType(), False),
        T.StructField("person_id", T.IntegerType(), False),
        T.StructField("payer_plan_period_start_date", T.DateType(), False),
        T.StructField("payer_plan_period_end_date", T.DateType(), False),
        T.StructField("payer_concept_id", T.IntegerType(), True),
        T.StructField("payer_source_value", T.StringType(), True),
        T.StructField("payer_source_concept_id", T.IntegerType(), True),
        T.StructField("plan_concept_id", T.IntegerType(), True),
        T.StructField("plan_source_value", T.StringType(), True),
        T.StructField("plan_source_concept_id", T.IntegerType(), True),
        T.StructField("sponsor_concept_id", T.IntegerType(), True),
        T.StructField("sponsor_source_value", T.StringType(), True),
        T.StructField("sponsor_source_concept_id", T.IntegerType(), True),
        T.StructField("family_source_value", T.StringType(), True),
        T.StructField("stop_reason_concept_id", T.IntegerType(), True),
        T.StructField("stop_reason_source_value", T.StringType(), True),
        T.StructField("stop_reason_source_concept_id", T.IntegerType(), True),
    ]
)

OBSERVATION_PERIOD_SCHEMA = T.StructType(
    [
        T.StructField("observation_period_id", T.IntegerType(), False),
        T.StructField("person_id", T.IntegerType(), False),
        T.StructField("observation_period_start_date", T.DateType(), False),
        T.StructField("observation_period_end_date", T.DateType(), False),
        T.StructField("period_type_concept_id", T.IntegerType(), False),
    ]
)


def build_payer_plan_period(
    spark: SparkSession,
    eob_df: DataFrame | None,
    person_id_map_df: DataFrame,
) -> DataFrame:
    """Derive `cdm.payer_plan_period` from ExplanationOfBenefit Coverage + billablePeriod."""
    if eob_df is None:
        return spark.createDataFrame([], schema=PAYER_PLAN_PERIOD_SCHEMA)

    eob = eob_df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])

    # Contained Coverage payor[0].display
    contained_payer = F.lit(None).cast("string")
    if safe_array_col(eob, "contained") is not None and has_path(
        eob.schema, "contained.resourceType"
    ):
        cov_elem = F.element_at(
            F.filter(F.col("contained"), lambda c: c["resourceType"] == F.lit("Coverage")),
            1,
        )
        if has_path(eob.schema, "contained.payor.display"):
            contained_payer = F.element_at(cov_elem["payor"], 1)["display"].cast("string")

    # Fallback: insurance[0].coverage.display
    ins_payer = F.lit(None).cast("string")
    if safe_array_col(eob, "insurance") is not None and has_path(
        eob.schema, "insurance.coverage.display"
    ):
        ins_payer = F.element_at(F.col("insurance"), 1)["coverage"]["display"].cast("string")

    payer_name = F.coalesce(contained_payer, ins_payer, F.lit("Unknown Payer"))
    start_date = F.to_date(parse_fhir_timestamp(safe_col(eob, "billablePeriod.start")))
    end_date = F.coalesce(
        F.to_date(parse_fhir_timestamp(safe_col(eob, "billablePeriod.end"))),
        start_date,
    )

    prepped = (
        eob.select(
            extract_direct_ref_id(safe_col(eob, "patient.reference"), "Patient").alias(
                "_fhir_patient_id"
            ),
            truncate_varchar(payer_name, 50).alias("_payer_name"),
            start_date.alias("_start_date"),
            F.when(end_date < start_date, start_date).otherwise(end_date).alias("_end_date"),
        )
        .filter(F.col("_start_date").isNotNull())
    )

    p_map = person_id_map_df.select("person_id", "fhir_patient_id")
    joined = prepped.join(
        p_map, prepped["_fhir_patient_id"] == p_map["fhir_patient_id"], how="inner"
    )

    aggregated = joined.groupBy("person_id", "_payer_name").agg(
        F.min("_start_date").alias("payer_plan_period_start_date"),
        F.max("_end_date").alias("payer_plan_period_end_date"),
    )

    keyed = assign_surrogate_key(
        aggregated,
        ["person_id", "payer_plan_period_start_date", "_payer_name"],
        "payer_plan_period_id",
    )

    return keyed.select(
        F.col("payer_plan_period_id").cast("int"),
        F.col("person_id").cast("int"),
        F.col("payer_plan_period_start_date"),
        F.col("payer_plan_period_end_date"),
        F.lit(CONCEPT_NO_MATCH).cast("int").alias("payer_concept_id"),
        F.col("_payer_name").alias("payer_source_value"),
        F.lit(CONCEPT_NO_MATCH).cast("int").alias("payer_source_concept_id"),
        F.lit(CONCEPT_NO_MATCH).cast("int").alias("plan_concept_id"),
        F.col("_payer_name").alias("plan_source_value"),
        F.lit(CONCEPT_NO_MATCH).cast("int").alias("plan_source_concept_id"),
        F.lit(None).cast("int").alias("sponsor_concept_id"),
        F.lit(None).cast("string").alias("sponsor_source_value"),
        F.lit(None).cast("int").alias("sponsor_source_concept_id"),
        F.lit(None).cast("string").alias("family_source_value"),
        F.lit(None).cast("int").alias("stop_reason_concept_id"),
        F.lit(None).cast("string").alias("stop_reason_source_value"),
        F.lit(None).cast("int").alias("stop_reason_source_concept_id"),
    )


def build_observation_period(
    spark: SparkSession,
    person_df: DataFrame,
    death_df: DataFrame,
    *,
    visit_occurrence_df: DataFrame,
    condition_occurrence_df: DataFrame,
    drug_exposure_df: DataFrame,
    procedure_occurrence_df: DataFrame,
    measurement_df: DataFrame,
    observation_df: DataFrame,
) -> DataFrame:
    """Derive one `cdm.observation_period` row per person clamped to [birth_date, death_date]."""
    event_spans = [
        visit_occurrence_df.select(
            F.col("person_id"),
            F.col("visit_start_date").alias("_ev_start"),
            F.coalesce(F.col("visit_end_date"), F.col("visit_start_date")).alias("_ev_end"),
        ),
        condition_occurrence_df.select(
            F.col("person_id"),
            F.col("condition_start_date").alias("_ev_start"),
            F.coalesce(F.col("condition_end_date"), F.col("condition_start_date")).alias("_ev_end"),
        ),
        drug_exposure_df.select(
            F.col("person_id"),
            F.col("drug_exposure_start_date").alias("_ev_start"),
            F.coalesce(
                F.col("drug_exposure_end_date"), F.col("drug_exposure_start_date")
            ).alias("_ev_end"),
        ),
        procedure_occurrence_df.select(
            F.col("person_id"),
            F.col("procedure_date").alias("_ev_start"),
            F.coalesce(F.col("procedure_end_date"), F.col("procedure_date")).alias("_ev_end"),
        ),
        measurement_df.select(
            F.col("person_id"),
            F.col("measurement_date").alias("_ev_start"),
            F.col("measurement_date").alias("_ev_end"),
        ),
        observation_df.select(
            F.col("person_id"),
            F.col("observation_date").alias("_ev_start"),
            F.col("observation_date").alias("_ev_end"),
        ),
    ]

    all_events = event_spans[0]
    for span in event_spans[1:]:
        all_events = all_events.unionByName(span)

    per_person_events = all_events.groupBy("person_id").agg(
        F.min("_ev_start").alias("_min_ev_start"),
        F.max("_ev_end").alias("_max_ev_end"),
    )

    person_bounds = person_df.select(
        F.col("person_id"),
        F.coalesce(
            F.to_date(F.col("birth_datetime")),
            F.make_date(
                F.col("year_of_birth"),
                F.coalesce(F.col("month_of_birth"), F.lit(1)),
                F.coalesce(F.col("day_of_birth"), F.lit(1)),
            ),
        ).alias("_birth_date"),
    ).join(
        death_df.select("person_id", "death_date"),
        on="person_id",
        how="left",
    )

    joined = person_bounds.join(per_person_events, on="person_id", how="left")

    raw_start = F.coalesce(F.col("_min_ev_start"), F.col("_birth_date"))
    clamped_start = F.when(raw_start < F.col("_birth_date"), F.col("_birth_date")).otherwise(
        raw_start
    )

    raw_end = F.coalesce(F.col("_max_ev_end"), clamped_start)
    clamped_end_death = F.when(
        F.col("death_date").isNotNull() & (raw_end > F.col("death_date")),
        F.col("death_date"),
    ).otherwise(raw_end)
    final_end = F.when(clamped_end_death < clamped_start, clamped_start).otherwise(
        clamped_end_death
    )

    periods = joined.select(
        F.col("person_id").cast("int"),
        clamped_start.alias("observation_period_start_date"),
        final_end.alias("observation_period_end_date"),
        F.lit(CONCEPT_TYPE_EHR).cast("int").alias("period_type_concept_id"),
    )

    keyed = assign_surrogate_key(periods, ["person_id"], "observation_period_id")
    return keyed.select(
        F.col("observation_period_id").cast("int"),
        F.col("person_id").cast("int"),
        F.col("observation_period_start_date"),
        F.col("observation_period_end_date"),
        F.col("period_type_concept_id").cast("int"),
    )
