variable "name_prefix" {
  description = "Resource naming prefix (<project>-<env>)."
  type        = string
}

variable "account_id" {
  description = "AWS account ID for least-privilege ARN scoping."
  type        = string
}

variable "aws_region" {
  description = "AWS region for least-privilege ARN scoping."
  type        = string
}

variable "raw_fhir_bucket_arn" {
  description = "ARN of the raw FHIR R4 landing S3 bucket."
  type        = string
}

variable "healthlake_export_bucket_arn" {
  description = "ARN of the HealthLake bulk export S3 bucket."
  type        = string
}

variable "glue_assets_bucket_arn" {
  description = "ARN of the Glue assets and staging S3 bucket."
  type        = string
}

variable "glue_catalog_database_name" {
  description = "Name of the AWS Glue Data Catalog database."
  type        = string
  default     = "omop_cdm_v54"
}

variable "aurora_master_secret_arn" {
  description = "Optional Secrets Manager ARN for Aurora master credentials (empty when AWS-only resources are disabled)."
  type        = string
  default     = ""
}
