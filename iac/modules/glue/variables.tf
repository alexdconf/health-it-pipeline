variable "name_prefix" {
  description = "Resource naming prefix (<project>-<env>)."
  type        = string
}

variable "glue_role_arn" {
  description = "ARN of the IAM execution role for the Glue ETL job."
  type        = string
}

variable "glue_assets_bucket" {
  description = "Name of the S3 bucket hosting Glue scripts and temporary staging."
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
