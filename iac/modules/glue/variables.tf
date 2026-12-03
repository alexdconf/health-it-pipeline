variable "name_prefix" {
  description = "Resource naming prefix (<project>-<env>)."
  type        = string
}

variable "glue_role_arn" {
  description = "ARN of the IAM execution role for the Glue ETL job."
  type        = string
}

variable "glue_assets_bucket" {
  description = "Name of the S3 bucket hosting Glue scripts, vocab Parquet, and temporary staging."
  type        = string
}

variable "healthlake_export_bucket" {
  description = "Name of the S3 bucket hosting HealthLake FHIR R4 bulk NDJSON exports."
  type        = string
}

variable "glue_version" {
  description = "AWS Glue runtime version."
  type        = string
}

variable "glue_worker_type" {
  description = "AWS Glue worker type."
  type        = string
}

variable "glue_number_of_workers" {
  description = "Number of AWS Glue workers."
  type        = number
}

variable "catalog_database_name" {
  description = "Name of the Glue Data Catalog database."
  type        = string
}

variable "private_subnet_id" {
  description = "Private subnet ID for the Glue VPC network connection."
  type        = string
}

variable "subnet_availability_zone" {
  description = "Availability zone of private_subnet_id."
  type        = string
}

variable "glue_security_group_id" {
  description = "Security group ID attached to Glue ETL ENIs."
  type        = string
}

variable "aurora_cluster_endpoint" {
  description = "Writer endpoint of the Aurora PostgreSQL cluster."
  type        = string
}

variable "aurora_database_name" {
  description = "Target OMOP database name on the Aurora PostgreSQL cluster."
  type        = string
}

variable "aurora_master_secret_arn" {
  description = "Secrets Manager ARN storing Aurora PostgreSQL master credentials."
  type        = string
}
