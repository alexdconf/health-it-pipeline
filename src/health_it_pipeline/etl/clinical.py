"""Clinical event mappers: condition_occurrence, drug_exposure, procedure_occurrence,
measurement, and observation (including Observation.component[] explosion, domain routing,
MedicationRequest -> Medication join, and AllergyIntolerance union).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from health_it_pipeline.etl.common import (
    CONCEPT_TYPE_EHR,
    CONCEPT_TYPE_EHR_ADMIN,
    CONCEPT_TYPE_EHR_RX,
    assign_surrogate_key,
    extract_direct_ref_id,
    has_path,
    map_source_code_to_standard,
    parse_fhir_timestamp,
    safe_array_col,
    safe_col,
    truncate_varchar,
)

UCUM_SYSTEM = "http://unitsofmeasure.org"

CONDITION_OCCURRENCE_SCHEMA = T.StructType(
    [
        T.StructField("condition_occurrence_id", T.IntegerType(), False),
        T.StructField("person_id", T.IntegerType(), False),
        T.StructField("condition_concept_id", T.IntegerType(), False),
        T.StructField("condition_start_date", T.DateType(), False),
        T.StructField("condition_start_datetime", T.TimestampType(), True),
        T.StructField("condition_end_date", T.DateType(), True),
        T.StructField("condition_end_datetime", T.TimestampType(), True),
        T.StructField("condition_type_concept_id", T.IntegerType(), False),
        T.StructField("condition_status_concept_id", T.IntegerType(), True),
        T.StructField("stop_reason", T.StringType(), True),
        T.StructField("provider_id", T.IntegerType(), True),
        T.StructField("visit_occurrence_id", T.IntegerType(), True),
        T.StructField("visit_detail_id", T.IntegerType(), True),
        T.StructField("condition_source_value", T.StringType(), True),
        T.StructField("condition_source_concept_id", T.IntegerType(), True),
        T.StructField("condition_status_source_value", T.StringType(), True),
    ]
)

DRUG_EXPOSURE_SCHEMA = T.StructType(
    [
        T.StructField("drug_exposure_id", T.IntegerType(), False),
        T.StructField("person_id", T.IntegerType(), False),
        T.StructField("drug_concept_id", T.IntegerType(), False),
        T.StructField("drug_exposure_start_date", T.DateType(), False),
        T.StructField("drug_exposure_start_datetime", T.TimestampType(), True),
        T.StructField("drug_exposure_end_date", T.DateType(), False),
        T.StructField("drug_exposure_end_datetime", T.TimestampType(), True),
        T.StructField("verbatim_end_date", T.DateType(), True),
        T.StructField("drug_type_concept_id", T.IntegerType(), False),
        T.StructField("stop_reason", T.StringType(), True),
        T.StructField("refills", T.IntegerType(), True),
        T.StructField("quantity", T.DoubleType(), True),
        T.StructField("days_supply", T.IntegerType(), True),
        T.StructField("sig", T.StringType(), True),
        T.StructField("route_concept_id", T.IntegerType(), True),
        T.StructField("lot_number", T.StringType(), True),
        T.StructField("provider_id", T.IntegerType(), True),
        T.StructField("visit_occurrence_id", T.IntegerType(), True),
        T.StructField("visit_detail_id", T.IntegerType(), True),
        T.StructField("drug_source_value", T.StringType(), True),
        T.StructField("drug_source_concept_id", T.IntegerType(), True),
        T.StructField("route_source_value", T.StringType(), True),
        T.StructField("dose_unit_source_value", T.StringType(), True),
    ]
)

PROCEDURE_OCCURRENCE_SCHEMA = T.StructType(
    [
        T.StructField("procedure_occurrence_id", T.IntegerType(), False),
        T.StructField("person_id", T.IntegerType(), False),
        T.StructField("procedure_concept_id", T.IntegerType(), False),
        T.StructField("procedure_date", T.DateType(), False),
        T.StructField("procedure_datetime", T.TimestampType(), True),
        T.StructField("procedure_end_date", T.DateType(), True),
        T.StructField("procedure_end_datetime", T.TimestampType(), True),
        T.StructField("procedure_type_concept_id", T.IntegerType(), False),
        T.StructField("modifier_concept_id", T.IntegerType(), True),
        T.StructField("quantity", T.IntegerType(), True),
        T.StructField("provider_id", T.IntegerType(), True),
        T.StructField("visit_occurrence_id", T.IntegerType(), True),
        T.StructField("visit_detail_id", T.IntegerType(), True),
        T.StructField("procedure_source_value", T.StringType(), True),
        T.StructField("procedure_source_concept_id", T.IntegerType(), True),
        T.StructField("modifier_source_value", T.StringType(), True),
    ]
)

MEASUREMENT_SCHEMA = T.StructType(
    [
        T.StructField("measurement_id", T.IntegerType(), False),
        T.StructField("person_id", T.IntegerType(), False),
        T.StructField("measurement_concept_id", T.IntegerType(), False),
        T.StructField("measurement_date", T.DateType(), False),
        T.StructField("measurement_datetime", T.TimestampType(), True),
        T.StructField("measurement_time", T.StringType(), True),
        T.StructField("measurement_type_concept_id", T.IntegerType(), False),
        T.StructField("operator_concept_id", T.IntegerType(), True),
        T.StructField("value_as_number", T.DoubleType(), True),
        T.StructField("value_as_concept_id", T.IntegerType(), True),
        T.StructField("unit_concept_id", T.IntegerType(), True),
        T.StructField("range_low", T.DoubleType(), True),
        T.StructField("range_high", T.DoubleType(), True),
        T.StructField("provider_id", T.IntegerType(), True),
        T.StructField("visit_occurrence_id", T.IntegerType(), True),
        T.StructField("visit_detail_id", T.IntegerType(), True),
        T.StructField("measurement_source_value", T.StringType(), True),
        T.StructField("measurement_source_concept_id", T.IntegerType(), True),
        T.StructField("unit_source_value", T.StringType(), True),
        T.StructField("unit_source_concept_id", T.IntegerType(), True),
        T.StructField("value_source_value", T.StringType(), True),
        T.StructField("measurement_event_id", T.IntegerType(), True),
        T.StructField("meas_event_field_concept_id", T.IntegerType(), True),
    ]
)

OBSERVATION_SCHEMA = T.StructType(
    [
        T.StructField("observation_id", T.IntegerType(), False),
        T.StructField("person_id", T.IntegerType(), False),
        T.StructField("observation_concept_id", T.IntegerType(), False),
        T.StructField("observation_date", T.DateType(), False),
        T.StructField("observation_datetime", T.TimestampType(), True),
        T.StructField("observation_type_concept_id", T.IntegerType(), False),
        T.StructField("value_as_number", T.DoubleType(), True),
        T.StructField("value_as_string", T.StringType(), True),
        T.StructField("value_as_concept_id", T.IntegerType(), True),
        T.StructField("qualifier_concept_id", T.IntegerType(), True),
        T.StructField("unit_concept_id", T.IntegerType(), True),
        T.StructField("provider_id", T.IntegerType(), True),
        T.StructField("visit_occurrence_id", T.IntegerType(), True),
        T.StructField("visit_detail_id", T.IntegerType(), True),
        T.StructField("observation_source_value", T.StringType(), True),
        T.StructField("observation_source_concept_id", T.IntegerType(), True),
        T.StructField("unit_source_value", T.StringType(), True),
        T.StructField("qualifier_source_value", T.StringType(), True),
        T.StructField("value_source_value", T.StringType(), True),
        T.StructField("observation_event_id", T.IntegerType(), True),
        T.StructField("obs_event_field_concept_id", T.IntegerType(), True),
    ]
)


@dataclass(frozen=True)
class ClinicalResult:
    condition_occurrence: DataFrame
    drug_exposure: DataFrame
    procedure_occurrence: DataFrame
    measurement: DataFrame
    observation: DataFrame


def _first_coding(df: DataFrame, coding_array_path: str) -> tuple[Column, Column]:
    """Safely extract (system, code) from `<path>[0]`."""
    if safe_array_col(df, coding_array_path) is None:
        return F.lit(None).cast("string"), F.lit(None).cast("string")
    elem = F.element_at(F.col(coding_array_path), 1)
    sys_col = (
        elem["system"].cast("string")
        if has_path(df.schema, f"{coding_array_path}.system")
        else F.lit(None).cast("string")
    )
    code_col = (
        elem["code"].cast("string")
        if has_path(df.schema, f"{coding_array_path}.code")
        else F.lit(None).cast("string")
    )
    return sys_col, code_col


def build_condition_occurrence(
    spark: SparkSession,
    conditions_df: DataFrame | None,
    person_id_map_df: DataFrame,
    visit_lookup_df: DataFrame,
    vocab_lookup_df: DataFrame,
) -> DataFrame:
    """Map FHIR `Condition` -> `cdm.condition_occurrence`."""
    if conditions_df is None:
        return spark.createDataFrame([], schema=CONDITION_OCCURRENCE_SCHEMA)

    cond = conditions_df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])
    sys_col, code_col = _first_coding(cond, "code.coding")
    start_ts = F.coalesce(
        parse_fhir_timestamp(safe_col(cond, "onsetDateTime")),
        parse_fhir_timestamp(safe_col(cond, "recordedDate")),
    )
    end_ts = parse_fhir_timestamp(safe_col(cond, "abatementDateTime"))

    prepped = (
        cond.withColumn(
            "_fhir_patient_id",
            extract_direct_ref_id(safe_col(cond, "subject.reference"), "Patient"),
        )
        .withColumn(
            "_fhir_encounter_id",
            extract_direct_ref_id(safe_col(cond, "encounter.reference"), "Encounter"),
        )
        .withColumn("_code_sys", sys_col)
        .withColumn("_code_val", code_col)
        .withColumn("_start_ts", start_ts)
        .withColumn("_end_ts", end_ts)
        .filter(F.col("_start_ts").isNotNull())
    )

    p_map = person_id_map_df.select("person_id", "fhir_patient_id")
    joined = prepped.join(
        p_map, prepped["_fhir_patient_id"] == p_map["fhir_patient_id"], how="inner"
    ).join(
        visit_lookup_df,
        prepped["_fhir_encounter_id"] == visit_lookup_df["fhir_encounter_id"],
        how="left",
    )

    mapped = map_source_code_to_standard(
        joined,
        vocab_lookup_df,
        system_col="_code_sys",
        code_col="_code_val",
        standard_col_out="_cond_cid",
        source_concept_col_out="_cond_src_cid",
    )

    keyed = assign_surrogate_key(mapped, ["id"], "condition_occurrence_id")
    return keyed.select(
        F.col("condition_occurrence_id").cast("int"),
        F.col("person_id").cast("int"),
        F.col("_cond_cid").cast("int").alias("condition_concept_id"),
        F.to_date(F.col("_start_ts")).alias("condition_start_date"),
        F.col("_start_ts").alias("condition_start_datetime"),
        F.to_date(F.col("_end_ts")).alias("condition_end_date"),
        F.col("_end_ts").alias("condition_end_datetime"),
        F.lit(CONCEPT_TYPE_EHR).cast("int").alias("condition_type_concept_id"),
        F.lit(None).cast("int").alias("condition_status_concept_id"),
        F.lit(None).cast("string").alias("stop_reason"),
        F.lit(None).cast("int").alias("provider_id"),
        F.col("visit_occurrence_id").cast("int"),
        F.col("visit_occurrence_id").cast("int").alias("visit_detail_id"),
        truncate_varchar(F.col("_code_val"), 50).alias("condition_source_value"),
        F.col("_cond_src_cid").cast("int").alias("condition_source_concept_id"),
        F.lit(None).cast("string").alias("condition_status_source_value"),
    )


def build_drug_exposure(
    spark: SparkSession,
    med_requests_df: DataFrame | None,
    medications_df: DataFrame | None,
    med_admins_df: DataFrame | None,
    immunizations_df: DataFrame | None,
    person_id_map_df: DataFrame,
    visit_lookup_df: DataFrame,
    vocab_lookup_df: DataFrame,
) -> DataFrame:
    """Map MedicationRequest (+ Medication), MedicationAdministration, and Immunization."""
    drug_parts: list[DataFrame] = []

    # Prepare Medication lookup (Medication.id -> system, code)
    med_lkp_schema = T.StructType(
        [
            T.StructField("_med_id", T.StringType(), False),
            T.StructField("_med_ref_sys", T.StringType(), True),
            T.StructField("_med_ref_code", T.StringType(), True),
        ]
    )
    if medications_df is not None:
        m_sys, m_code = _first_coding(medications_df, "code.coding")
        med_lkp = (
            medications_df.filter(F.col("id").isNotNull())
            .dropDuplicates(["id"])
            .select(
                F.col("id").cast("string").alias("_med_id"),
                m_sys.alias("_med_ref_sys"),
                m_code.alias("_med_ref_code"),
            )
        )
    else:
        med_lkp = spark.createDataFrame([], schema=med_lkp_schema)

    # 1. MedicationRequest (inline medicationCodeableConcept OR medicationReference -> Medication)
    if med_requests_df is not None:
        mr = med_requests_df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])
        mr_sys, mr_code = _first_coding(mr, "medicationCodeableConcept.coding")
        mr_med_id = extract_direct_ref_id(
            safe_col(mr, "medicationReference.reference"), "Medication"
        )
        mr_joined = mr.withColumn("_mr_med_id", mr_med_id).join(
            F.broadcast(med_lkp), F.col("_mr_med_id") == med_lkp["_med_id"], how="left"
        )
        mr_start = parse_fhir_timestamp(safe_col(mr_joined, "authoredOn"))
        drug_parts.append(
            mr_joined.select(
                F.concat(F.lit("MedicationRequest:"), F.col("id")).alias("_src_key"),
                extract_direct_ref_id(
                    safe_col(mr_joined, "subject.reference"), "Patient"
                ).alias("_fhir_patient_id"),
                extract_direct_ref_id(
                    safe_col(mr_joined, "encounter.reference"), "Encounter"
                ).alias("_fhir_encounter_id"),
                F.coalesce(mr_sys, F.col("_med_ref_sys")).alias("_code_sys"),
                F.coalesce(mr_code, F.col("_med_ref_code")).alias("_code_val"),
                mr_start.alias("_start_ts"),
                mr_start.alias("_end_ts"),
                F.lit(CONCEPT_TYPE_EHR_RX).cast("int").alias("_type_cid"),
            )
        )

    # 2. MedicationAdministration
    if med_admins_df is not None:
        ma = med_admins_df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])
        ma_sys, ma_code = _first_coding(ma, "medicationCodeableConcept.coding")
        ma_med_id = extract_direct_ref_id(
            safe_col(ma, "medicationReference.reference"), "Medication"
        )
        ma_joined = ma.withColumn("_ma_med_id", ma_med_id).join(
            F.broadcast(med_lkp), F.col("_ma_med_id") == med_lkp["_med_id"], how="left"
        )
        ma_start = F.coalesce(
            parse_fhir_timestamp(safe_col(ma_joined, "effectiveDateTime")),
            parse_fhir_timestamp(safe_col(ma_joined, "effectivePeriod.start")),
        )
        ma_end = F.coalesce(
            parse_fhir_timestamp(safe_col(ma_joined, "effectivePeriod.end")), ma_start
        )
        drug_parts.append(
            ma_joined.select(
                F.concat(F.lit("MedicationAdministration:"), F.col("id")).alias("_src_key"),
                extract_direct_ref_id(
                    safe_col(ma_joined, "subject.reference"), "Patient"
                ).alias("_fhir_patient_id"),
                extract_direct_ref_id(
                    safe_col(ma_joined, "context.reference"), "Encounter"
                ).alias("_fhir_encounter_id"),
                F.coalesce(ma_sys, F.col("_med_ref_sys")).alias("_code_sys"),
                F.coalesce(ma_code, F.col("_med_ref_code")).alias("_code_val"),
                ma_start.alias("_start_ts"),
                ma_end.alias("_end_ts"),
                F.lit(CONCEPT_TYPE_EHR_ADMIN).cast("int").alias("_type_cid"),
            )
        )

    # 3. Immunization
    if immunizations_df is not None:
        imm = immunizations_df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])
        imm_sys, imm_code = _first_coding(imm, "vaccineCode.coding")
        imm_start = parse_fhir_timestamp(safe_col(imm, "occurrenceDateTime"))
        drug_parts.append(
            imm.select(
                F.concat(F.lit("Immunization:"), F.col("id")).alias("_src_key"),
                extract_direct_ref_id(safe_col(imm, "patient.reference"), "Patient").alias(
                    "_fhir_patient_id"
                ),
                extract_direct_ref_id(safe_col(imm, "encounter.reference"), "Encounter").alias(
                    "_fhir_encounter_id"
                ),
                imm_sys.alias("_code_sys"),
                imm_code.alias("_code_val"),
                imm_start.alias("_start_ts"),
                imm_start.alias("_end_ts"),
                F.lit(CONCEPT_TYPE_EHR_ADMIN).cast("int").alias("_type_cid"),
            )
        )

    if not drug_parts:
        return spark.createDataFrame([], schema=DRUG_EXPOSURE_SCHEMA)

    unioned = drug_parts[0]
    for part in drug_parts[1:]:
        unioned = unioned.unionByName(part)

    unioned = unioned.filter(F.col("_start_ts").isNotNull())
    p_map = person_id_map_df.select("person_id", "fhir_patient_id")
    joined = unioned.join(
        p_map, unioned["_fhir_patient_id"] == p_map["fhir_patient_id"], how="inner"
    ).join(
        visit_lookup_df,
        unioned["_fhir_encounter_id"] == visit_lookup_df["fhir_encounter_id"],
        how="left",
    )

    mapped = map_source_code_to_standard(
        joined,
        vocab_lookup_df,
        system_col="_code_sys",
        code_col="_code_val",
        standard_col_out="_drug_cid",
        source_concept_col_out="_drug_src_cid",
    )

    keyed = assign_surrogate_key(mapped, ["_src_key"], "drug_exposure_id")
    end_ts_safe = F.when(
        F.col("_end_ts").isNull() | (F.col("_end_ts") < F.col("_start_ts")),
        F.col("_start_ts"),
    ).otherwise(F.col("_end_ts"))

    return keyed.select(
        F.col("drug_exposure_id").cast("int"),
        F.col("person_id").cast("int"),
        F.col("_drug_cid").cast("int").alias("drug_concept_id"),
        F.to_date(F.col("_start_ts")).alias("drug_exposure_start_date"),
        F.col("_start_ts").alias("drug_exposure_start_datetime"),
        F.to_date(end_ts_safe).alias("drug_exposure_end_date"),
        end_ts_safe.alias("drug_exposure_end_datetime"),
        F.lit(None).cast("date").alias("verbatim_end_date"),
        F.col("_type_cid").cast("int").alias("drug_type_concept_id"),
        F.lit(None).cast("string").alias("stop_reason"),
        F.lit(None).cast("int").alias("refills"),
        F.lit(None).cast("double").alias("quantity"),
        F.lit(None).cast("int").alias("days_supply"),
        F.lit(None).cast("string").alias("sig"),
        F.lit(None).cast("int").alias("route_concept_id"),
        F.lit(None).cast("string").alias("lot_number"),
        F.lit(None).cast("int").alias("provider_id"),
        F.col("visit_occurrence_id").cast("int"),
        F.col("visit_occurrence_id").cast("int").alias("visit_detail_id"),
        truncate_varchar(F.col("_code_val"), 50).alias("drug_source_value"),
        F.col("_drug_src_cid").cast("int").alias("drug_source_concept_id"),
        F.lit(None).cast("string").alias("route_source_value"),
        F.lit(None).cast("string").alias("dose_unit_source_value"),
    )


def build_procedure_occurrence(
    spark: SparkSession,
    procedures_df: DataFrame | None,
    person_id_map_df: DataFrame,
    visit_lookup_df: DataFrame,
    vocab_lookup_df: DataFrame,
) -> DataFrame:
    """Map FHIR `Procedure` -> `cdm.procedure_occurrence`."""
    if procedures_df is None:
        return spark.createDataFrame([], schema=PROCEDURE_OCCURRENCE_SCHEMA)

    proc = procedures_df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])
    sys_col, code_col = _first_coding(proc, "code.coding")
    start_ts = F.coalesce(
        parse_fhir_timestamp(safe_col(proc, "performedPeriod.start")),
        parse_fhir_timestamp(safe_col(proc, "performedDateTime")),
    )
    end_ts = parse_fhir_timestamp(safe_col(proc, "performedPeriod.end"))

    prepped = (
        proc.withColumn(
            "_fhir_patient_id",
            extract_direct_ref_id(safe_col(proc, "subject.reference"), "Patient"),
        )
        .withColumn(
            "_fhir_encounter_id",
            extract_direct_ref_id(safe_col(proc, "encounter.reference"), "Encounter"),
        )
        .withColumn("_code_sys", sys_col)
        .withColumn("_code_val", code_col)
        .withColumn("_start_ts", start_ts)
        .withColumn("_end_ts", end_ts)
        .filter(F.col("_start_ts").isNotNull())
    )

    p_map = person_id_map_df.select("person_id", "fhir_patient_id")
    joined = prepped.join(
        p_map, prepped["_fhir_patient_id"] == p_map["fhir_patient_id"], how="inner"
    ).join(
        visit_lookup_df,
        prepped["_fhir_encounter_id"] == visit_lookup_df["fhir_encounter_id"],
        how="left",
    )

    mapped = map_source_code_to_standard(
        joined,
        vocab_lookup_df,
        system_col="_code_sys",
        code_col="_code_val",
        standard_col_out="_proc_cid",
        source_concept_col_out="_proc_src_cid",
    )

    keyed = assign_surrogate_key(mapped, ["id"], "procedure_occurrence_id")
    return keyed.select(
        F.col("procedure_occurrence_id").cast("int"),
        F.col("person_id").cast("int"),
        F.col("_proc_cid").cast("int").alias("procedure_concept_id"),
        F.to_date(F.col("_start_ts")).alias("procedure_date"),
        F.col("_start_ts").alias("procedure_datetime"),
        F.to_date(F.col("_end_ts")).alias("procedure_end_date"),
        F.col("_end_ts").alias("procedure_end_datetime"),
        F.lit(CONCEPT_TYPE_EHR).cast("int").alias("procedure_type_concept_id"),
        F.lit(None).cast("int").alias("modifier_concept_id"),
        F.lit(None).cast("int").alias("quantity"),
        F.lit(None).cast("int").alias("provider_id"),
        F.col("visit_occurrence_id").cast("int"),
        F.col("visit_occurrence_id").cast("int").alias("visit_detail_id"),
        truncate_varchar(F.col("_code_val"), 50).alias("procedure_source_value"),
        F.col("_proc_src_cid").cast("int").alias("procedure_source_concept_id"),
        F.lit(None).cast("string").alias("modifier_source_value"),
    )


def build_measurements_and_observations(
    spark: SparkSession,
    observations_df: DataFrame | None,
    allergies_df: DataFrame | None,
    person_id_map_df: DataFrame,
    visit_lookup_df: DataFrame,
    vocab_lookup_df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Explode Observations, route by standard domain_id, and union AllergyIntolerance."""
    obs_rows_schema = T.StructType(
        [
            T.StructField("_src_key", T.StringType(), False),
            T.StructField("_fhir_patient_id", T.StringType(), True),
            T.StructField("_fhir_encounter_id", T.StringType(), True),
            T.StructField("_code_sys", T.StringType(), True),
            T.StructField("_code_val", T.StringType(), True),
            T.StructField("_obs_ts", T.TimestampType(), True),
            T.StructField("_val_num", T.DoubleType(), True),
            T.StructField("_val_str", T.StringType(), True),
            T.StructField("_val_sys", T.StringType(), True),
            T.StructField("_val_code", T.StringType(), True),
            T.StructField("_unit_sys", T.StringType(), True),
            T.StructField("_unit_code", T.StringType(), True),
            T.StructField("_unit_src", T.StringType(), True),
            T.StructField("_force_observation", T.BooleanType(), False),
        ]
    )

    parts: list[DataFrame] = []

    if observations_df is not None:
        obs = observations_df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])
        obs_ts = F.coalesce(
            parse_fhir_timestamp(safe_col(obs, "effectiveDateTime")),
            parse_fhir_timestamp(safe_col(obs, "issued")),
        )
        obs = (
            obs.withColumn(
                "_fhir_patient_id",
                extract_direct_ref_id(safe_col(obs, "subject.reference"), "Patient"),
            )
            .withColumn(
                "_fhir_encounter_id",
                extract_direct_ref_id(safe_col(obs, "encounter.reference"), "Encounter"),
            )
            .withColumn("_obs_ts", obs_ts)
            .filter(F.col("_obs_ts").isNotNull())
        )

        has_comp = safe_array_col(obs, "component") is not None
        if has_comp:
            comp_cond = F.col("component").isNotNull() & (F.size(F.col("component")) > 0)
            single_obs = obs.filter(~comp_cond)
            comp_obs = obs.filter(comp_cond)
        else:
            single_obs = obs
            comp_obs = None

        # Single-value observations
        s_sys, s_code = _first_coding(single_obs, "code.coding")
        v_sys, v_code = _first_coding(single_obs, "valueCodeableConcept.coding")
        v_text = safe_col(single_obs, "valueCodeableConcept.text")
        v_str = F.coalesce(safe_col(single_obs, "valueString"), v_text, v_code)
        parts.append(
            single_obs.select(
                F.concat(F.lit("Observation:"), F.col("id"), F.lit(":0")).alias("_src_key"),
                F.col("_fhir_patient_id"),
                F.col("_fhir_encounter_id"),
                s_sys.alias("_code_sys"),
                s_code.alias("_code_val"),
                F.col("_obs_ts"),
                safe_col(single_obs, "valueQuantity.value", "double").alias("_val_num"),
                v_str.alias("_val_str"),
                v_sys.alias("_val_sys"),
                v_code.alias("_val_code"),
                F.coalesce(
                    safe_col(single_obs, "valueQuantity.system"), F.lit(UCUM_SYSTEM)
                ).alias("_unit_sys"),
                safe_col(single_obs, "valueQuantity.code").alias("_unit_code"),
                F.coalesce(
                    safe_col(single_obs, "valueQuantity.unit"),
                    safe_col(single_obs, "valueQuantity.code"),
                ).alias("_unit_src"),
                F.lit(False).alias("_force_observation"),
            )
        )

        # Multi-component observations (e.g., Blood Pressure panel 85354-9)
        if comp_obs is not None:
            exploded = comp_obs.select(
                F.col("id"),
                F.col("_fhir_patient_id"),
                F.col("_fhir_encounter_id"),
                F.col("_obs_ts"),
                F.posexplode(F.col("component")).alias("_comp_idx", "_comp"),
            )
            c_sys, c_code = _first_coding(exploded, "_comp.code.coding")
            cv_sys, cv_code = _first_coding(exploded, "_comp.valueCodeableConcept.coding")
            cv_str = F.coalesce(
                safe_col(exploded, "_comp.valueString"),
                safe_col(exploded, "_comp.valueCodeableConcept.text"),
                cv_code,
            )
            parts.append(
                exploded.select(
                    F.concat(
                        F.lit("Observation:"),
                        F.col("id"),
                        F.lit(":"),
                        (F.col("_comp_idx") + F.lit(1)).cast("string"),
                    ).alias("_src_key"),
                    F.col("_fhir_patient_id"),
                    F.col("_fhir_encounter_id"),
                    c_sys.alias("_code_sys"),
                    c_code.alias("_code_val"),
                    F.col("_obs_ts"),
                    safe_col(exploded, "_comp.valueQuantity.value", "double").alias("_val_num"),
                    cv_str.alias("_val_str"),
                    cv_sys.alias("_val_sys"),
                    cv_code.alias("_val_code"),
                    F.coalesce(
                        safe_col(exploded, "_comp.valueQuantity.system"), F.lit(UCUM_SYSTEM)
                    ).alias("_unit_sys"),
                    safe_col(exploded, "_comp.valueQuantity.code").alias("_unit_code"),
                    F.coalesce(
                        safe_col(exploded, "_comp.valueQuantity.unit"),
                        safe_col(exploded, "_comp.valueQuantity.code"),
                    ).alias("_unit_src"),
                    F.lit(False).alias("_force_observation"),
                )
            )

    # AllergyIntolerance -> always routed to `observation`
    if allergies_df is not None:
        alg = allergies_df.filter(F.col("id").isNotNull()).dropDuplicates(["id"])
        a_sys, a_code = _first_coding(alg, "code.coding")
        a_ts = F.coalesce(
            parse_fhir_timestamp(safe_col(alg, "recordedDate")),
            parse_fhir_timestamp(safe_col(alg, "onsetDateTime")),
        )
        parts.append(
            alg.withColumn("_obs_ts", a_ts)
            .filter(F.col("_obs_ts").isNotNull())
            .select(
                F.concat(F.lit("AllergyIntolerance:"), F.col("id")).alias("_src_key"),
                extract_direct_ref_id(safe_col(alg, "patient.reference"), "Patient").alias(
                    "_fhir_patient_id"
                ),
                extract_direct_ref_id(safe_col(alg, "encounter.reference"), "Encounter").alias(
                    "_fhir_encounter_id"
                ),
                a_sys.alias("_code_sys"),
                a_code.alias("_code_val"),
                F.col("_obs_ts"),
                F.lit(None).cast("double").alias("_val_num"),
                F.lit(None).cast("string").alias("_val_str"),
                F.lit(None).cast("string").alias("_val_sys"),
                F.lit(None).cast("string").alias("_val_code"),
                F.lit(None).cast("string").alias("_unit_sys"),
                F.lit(None).cast("string").alias("_unit_code"),
                F.lit(None).cast("string").alias("_unit_src"),
                F.lit(True).alias("_force_observation"),
            )
        )

    if not parts:
        return (
            spark.createDataFrame([], schema=MEASUREMENT_SCHEMA),
            spark.createDataFrame([], schema=OBSERVATION_SCHEMA),
        )

    unioned = parts[0]
    for part in parts[1:]:
        unioned = unioned.unionByName(part)

    # Ensure schema compatibility even if parts were empty
    if len(unioned.columns) == 0:
        unioned = spark.createDataFrame([], schema=obs_rows_schema)

    p_map = person_id_map_df.select("person_id", "fhir_patient_id")
    joined = unioned.join(
        p_map, unioned["_fhir_patient_id"] == p_map["fhir_patient_id"], how="inner"
    ).join(
        visit_lookup_df,
        unioned["_fhir_encounter_id"] == visit_lookup_df["fhir_encounter_id"],
        how="left",
    )

    # Map main code -> standard concept + domain_id
    mapped = map_source_code_to_standard(
        joined,
        vocab_lookup_df,
        system_col="_code_sys",
        code_col="_code_val",
        standard_col_out="_std_cid",
        source_concept_col_out="_src_cid",
        domain_col_out="_domain_id",
    )

    # Map UCUM unit code
    mapped = map_source_code_to_standard(
        mapped,
        vocab_lookup_df,
        system_col="_unit_sys",
        code_col="_unit_code",
        standard_col_out="_unit_cid",
        source_concept_col_out="_unit_src_cid",
        default_vocab_id="UCUM",
    )

    # Map valueCodeableConcept
    mapped = map_source_code_to_standard(
        mapped,
        vocab_lookup_df,
        system_col="_val_sys",
        code_col="_val_code",
        standard_col_out="_val_cid",
        source_concept_col_out="_val_src_cid",
    )

    is_measurement = F.coalesce(
        (~F.col("_force_observation"))
        & (
            F.col("_domain_id").eqNullSafe(F.lit("Measurement"))
            | (F.col("_domain_id").isNull() & F.col("_val_num").isNotNull())
        ),
        F.lit(False),
    )

    meas_raw = mapped.filter(is_measurement)
    obs_raw = mapped.filter(~is_measurement)

    meas_keyed = assign_surrogate_key(meas_raw, ["_src_key"], "measurement_id")
    measurement_df = meas_keyed.select(
        F.col("measurement_id").cast("int"),
        F.col("person_id").cast("int"),
        F.col("_std_cid").cast("int").alias("measurement_concept_id"),
        F.to_date(F.col("_obs_ts")).alias("measurement_date"),
        F.col("_obs_ts").alias("measurement_datetime"),
        truncate_varchar(F.date_format(F.col("_obs_ts"), "HH:mm:ss"), 10).alias(
            "measurement_time"
        ),
        F.lit(CONCEPT_TYPE_EHR).cast("int").alias("measurement_type_concept_id"),
        F.lit(None).cast("int").alias("operator_concept_id"),
        F.col("_val_num").cast("double").alias("value_as_number"),
        F.when(F.col("_val_code").isNotNull(), F.col("_val_cid")).cast("int").alias(
            "value_as_concept_id"
        ),
        F.when(F.col("_unit_code").isNotNull(), F.col("_unit_cid")).cast("int").alias(
            "unit_concept_id"
        ),
        F.lit(None).cast("double").alias("range_low"),
        F.lit(None).cast("double").alias("range_high"),
        F.lit(None).cast("int").alias("provider_id"),
        F.col("visit_occurrence_id").cast("int"),
        F.col("visit_occurrence_id").cast("int").alias("visit_detail_id"),
        truncate_varchar(F.col("_code_val"), 50).alias("measurement_source_value"),
        F.col("_src_cid").cast("int").alias("measurement_source_concept_id"),
        truncate_varchar(F.col("_unit_src"), 50).alias("unit_source_value"),
        F.when(F.col("_unit_code").isNotNull(), F.col("_unit_src_cid")).cast("int").alias(
            "unit_source_concept_id"
        ),
        truncate_varchar(
            F.coalesce(F.col("_val_num").cast("string"), F.col("_val_str")), 50
        ).alias("value_source_value"),
        F.lit(None).cast("int").alias("measurement_event_id"),
        F.lit(None).cast("int").alias("meas_event_field_concept_id"),
    )

    obs_keyed = assign_surrogate_key(obs_raw, ["_src_key"], "observation_id")
    observation_df = obs_keyed.select(
        F.col("observation_id").cast("int"),
        F.col("person_id").cast("int"),
        F.col("_std_cid").cast("int").alias("observation_concept_id"),
        F.to_date(F.col("_obs_ts")).alias("observation_date"),
        F.col("_obs_ts").alias("observation_datetime"),
        F.lit(CONCEPT_TYPE_EHR).cast("int").alias("observation_type_concept_id"),
        F.col("_val_num").cast("double").alias("value_as_number"),
        truncate_varchar(F.col("_val_str"), 60).alias("value_as_string"),
        F.when(F.col("_val_code").isNotNull(), F.col("_val_cid")).cast("int").alias(
            "value_as_concept_id"
        ),
        F.lit(None).cast("int").alias("qualifier_concept_id"),
        F.when(F.col("_unit_code").isNotNull(), F.col("_unit_cid")).cast("int").alias(
            "unit_concept_id"
        ),
        F.lit(None).cast("int").alias("provider_id"),
        F.col("visit_occurrence_id").cast("int"),
        F.col("visit_occurrence_id").cast("int").alias("visit_detail_id"),
        truncate_varchar(F.col("_code_val"), 50).alias("observation_source_value"),
        F.col("_src_cid").cast("int").alias("observation_source_concept_id"),
        truncate_varchar(F.col("_unit_src"), 50).alias("unit_source_value"),
        F.lit(None).cast("string").alias("qualifier_source_value"),
        truncate_varchar(
            F.coalesce(F.col("_val_str"), F.col("_val_num").cast("string")), 50
        ).alias("value_source_value"),
        F.lit(None).cast("int").alias("observation_event_id"),
        F.lit(None).cast("int").alias("obs_event_field_concept_id"),
    )

    return measurement_df, observation_df


def build_clinical_tables(
    spark: SparkSession,
    *,
    conditions_df: DataFrame | None,
    med_requests_df: DataFrame | None,
    medications_df: DataFrame | None,
    med_admins_df: DataFrame | None,
    immunizations_df: DataFrame | None,
    procedures_df: DataFrame | None,
    observations_df: DataFrame | None,
    allergies_df: DataFrame | None,
    person_id_map_df: DataFrame,
    visit_lookup_df: DataFrame,
    vocab_lookup_df: DataFrame,
) -> ClinicalResult:
    """Build all clinical OMOP CDM v5.4 event tables."""
    condition_occurrence = build_condition_occurrence(
        spark, conditions_df, person_id_map_df, visit_lookup_df, vocab_lookup_df
    )
    drug_exposure = build_drug_exposure(
        spark,
        med_requests_df,
        medications_df,
        med_admins_df,
        immunizations_df,
        person_id_map_df,
        visit_lookup_df,
        vocab_lookup_df,
    )
    procedure_occurrence = build_procedure_occurrence(
        spark, procedures_df, person_id_map_df, visit_lookup_df, vocab_lookup_df
    )
    measurement, observation = build_measurements_and_observations(
        spark, observations_df, allergies_df, person_id_map_df, visit_lookup_df, vocab_lookup_df
    )
    return ClinicalResult(
        condition_occurrence=condition_occurrence,
        drug_exposure=drug_exposure,
        procedure_occurrence=procedure_occurrence,
        measurement=measurement,
        observation=observation,
    )
