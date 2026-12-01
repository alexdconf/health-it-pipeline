resource "aws_glue_catalog_database" "omop" {
  name        = var.catalog_database_name
  description = "OMOP CDM v5.4 Glue Data Catalog database for ${var.name_prefix}."
}

resource "aws_glue_job" "fhir_to_omop" {
  # checkov:skip=CKV_AWS_195:Deferred to Phase 6 (HIPAA hardening) — Glue Security Configuration with KMS encryption
  name              = "${var.name_prefix}-fhir-to-omop"
  description       = "PySpark ETL job transforming HL7 FHIR R4 bulk NDJSON to OMOP CDM v5.4."
  role_arn          = var.glue_role_arn
  glue_version      = var.glue_version
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers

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
  }

  execution_property {
    max_concurrent_runs = 1
  }
}
