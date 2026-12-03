resource "aws_glue_catalog_database" "omop" {
  name        = var.catalog_database_name
  description = "OMOP CDM v5.4 Glue Data Catalog database for ${var.name_prefix}."
}

resource "aws_glue_connection" "aurora_omop" {
  name            = "${var.name_prefix}-aurora-omop-network"
  description     = "Private VPC network connection allowing Glue ETL ENIs to reach Aurora PostgreSQL."
  connection_type = "NETWORK"

  physical_connection_requirements {
    availability_zone      = var.subnet_availability_zone
    security_group_id_list = [var.glue_security_group_id]
    subnet_id              = var.private_subnet_id
  }
}

resource "aws_glue_job" "fhir_to_omop" {
  # checkov:skip=CKV_AWS_195:Deferred to Phase 6 (HIPAA hardening) — Glue Security Configuration with KMS encryption
  name              = "${var.name_prefix}-fhir-to-omop"
  description       = "PySpark ETL job transforming HL7 FHIR R4 bulk NDJSON to OMOP CDM v5.4."
  role_arn          = var.glue_role_arn
  glue_version      = var.glue_version
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  connections       = [aws_glue_connection.aurora_omop.name]

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${var.glue_assets_bucket}/scripts/fhir_to_omop.py"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "true"
    "--TempDir"                          = "s3://${var.glue_assets_bucket}/temp/"
    "--extra-py-files"                   = "s3://${var.glue_assets_bucket}/scripts/health_it_pipeline.zip"
    "--extra-files" = join(",", [
      "s3://${var.glue_assets_bucket}/sql/omop_cdm_v54/post_load/drop_constraints_for_refresh.sql",
      "s3://${var.glue_assets_bucket}/sql/omop_cdm_v54/post_load/omop_cdm_v54_primary_keys.sql",
      "s3://${var.glue_assets_bucket}/sql/omop_cdm_v54/post_load/omop_cdm_v54_constraints.sql",
      "s3://${var.glue_assets_bucket}/sql/omop_cdm_v54/post_load/omop_cdm_v54_indices.sql",
    ])
    "--sql-dir"       = "."
    "--s3-input-path" = "s3://${var.healthlake_export_bucket}/export/latest/"
    "--s3-vocab-path" = "s3://${var.glue_assets_bucket}/vocab/"
    "--jdbc-url"      = "jdbc:postgresql://${var.aurora_cluster_endpoint}:5432/${var.aurora_database_name}"
    "--db-secret-arn" = var.aurora_master_secret_arn
  }

  execution_property {
    max_concurrent_runs = 1
  }
}
