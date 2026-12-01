output "raw_fhir_bucket_name" {
  description = "Name of the S3 bucket for raw FHIR R4 NDJSON landing."
  value       = module.storage.raw_fhir_bucket_name
}

output "raw_fhir_bucket_arn" {
  description = "ARN of the S3 bucket for raw FHIR R4 NDJSON landing."
  value       = module.storage.raw_fhir_bucket_arn
}

output "healthlake_export_bucket_name" {
  description = "Name of the S3 bucket for HealthLake FHIR bulk exports."
  value       = module.storage.healthlake_export_bucket_name
}

output "healthlake_export_bucket_arn" {
  description = "ARN of the S3 bucket for HealthLake FHIR bulk exports."
  value       = module.storage.healthlake_export_bucket_arn
}

output "glue_assets_bucket_name" {
  description = "Name of the S3 bucket for Glue scripts, temporary files, and staging."
  value       = module.storage.glue_assets_bucket_name
}

output "glue_assets_bucket_arn" {
  description = "ARN of the S3 bucket for Glue scripts, temporary files, and staging."
  value       = module.storage.glue_assets_bucket_arn
}

output "healthlake_data_access_role_name" {
  description = "Name of the IAM role used by AWS HealthLake for S3 import/export."
  value       = module.iam.healthlake_data_access_role_name
}

output "healthlake_data_access_role_arn" {
  description = "ARN of the IAM role used by AWS HealthLake for S3 import/export."
  value       = module.iam.healthlake_data_access_role_arn
}

output "glue_etl_role_name" {
  description = "Name of the IAM role used by AWS Glue for FHIR-to-OMOP ETL."
  value       = module.iam.glue_etl_role_name
}

output "glue_etl_role_arn" {
  description = "ARN of the IAM role used by AWS Glue for FHIR-to-OMOP ETL."
  value       = module.iam.glue_etl_role_arn
}

output "vpc_id" {
  description = "ID of the private VPC (AWS-only; null when enable_aws_only_resources = false)."
  value       = try(module.networking[0].vpc_id, null)
}

output "healthlake_datastore_id" {
  description = "ID of the AWS HealthLake FHIR R4 datastore (AWS-only)."
  value       = try(module.healthlake[0].datastore_id, null)
}

output "healthlake_datastore_endpoint" {
  description = "Endpoint URL of the AWS HealthLake FHIR R4 datastore (AWS-only)."
  value       = try(module.healthlake[0].datastore_endpoint, null)
}

output "glue_catalog_database_name" {
  description = "Name of the AWS Glue Data Catalog database for OMOP CDM v5.4 (AWS-only)."
  value       = try(module.glue[0].catalog_database_name, null)
}

output "glue_job_name" {
  description = "Name of the AWS Glue PySpark ETL job stub (AWS-only)."
  value       = try(module.glue[0].job_name, null)
}

output "aurora_cluster_endpoint" {
  description = "Writer endpoint of the Amazon Aurora PostgreSQL 16 cluster (AWS-only)."
  value       = try(module.aurora[0].cluster_endpoint, null)
}

output "aurora_cluster_arn" {
  description = "ARN of the Amazon Aurora PostgreSQL 16 cluster (AWS-only)."
  value       = try(module.aurora[0].cluster_arn, null)
}
