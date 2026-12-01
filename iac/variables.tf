variable "project_name" {
  description = "Short project identifier used as a resource naming prefix."
  type        = string
  default     = "health-it-pipeline"

  validation {
    condition     = can(regex("^[a-z0-9-]+$", var.project_name))
    error_message = "project_name must contain only lowercase alphanumeric characters and hyphens."
  }
}

variable "environment" {
  description = "Deployment environment name (dev, staging, or prod)."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod."
  }
}

variable "aws_region" {
  description = "AWS region for resource deployment."
  type        = string
  default     = "us-east-1"
}

variable "enable_aws_only_resources" {
  description = "Enable AWS-only modules (networking, HealthLake, Glue, Aurora). Defaults to true for static analysis and AWS deploys; overridden to false in LocalStack tests."
  type        = bool
  default     = true
}

variable "allowed_account_ids" {
  description = "Fail-closed AWS account allowlist. Defaults to LocalStack's fixed account ID (000000000000) so accidental workstation runs never target live AWS. CI/CD overrides via TF_VAR_allowed_account_ids."
  type        = list(string)
  default     = ["000000000000"]

  validation {
    condition     = length(var.allowed_account_ids) > 0 && alltrue([for id in var.allowed_account_ids : can(regex("^[0-9]{12}$", id))])
    error_message = "allowed_account_ids must contain one or more 12-digit AWS account IDs."
  }
}

variable "vpc_cidr" {
  description = "IPv4 CIDR block for the private data pipeline VPC."
  type        = string
  default     = "10.20.0.0/16"
}

variable "aurora_engine_version" {
  description = "Amazon Aurora PostgreSQL 16 engine version."
  type        = string
  default     = "16.6"
}

variable "aurora_instance_class" {
  description = "Aurora PostgreSQL DB instance class."
  type        = string
  default     = "db.t4g.medium"
}

variable "aurora_database_name" {
  description = "Initial database name for the OMOP CDM v5.4 warehouse."
  type        = string
  default     = "omop"
}

variable "aurora_master_username" {
  description = "Master username for Aurora PostgreSQL (password is managed via Secrets Manager)."
  type        = string
  default     = "omop_admin"
}

variable "glue_version" {
  description = "AWS Glue runtime version (5.0 provides Spark 3.5, Java 17, Python 3.11)."
  type        = string
  default     = "5.0"
}

variable "glue_worker_type" {
  description = "AWS Glue worker type for the FHIR-to-OMOP ETL job."
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "Number of AWS Glue workers for the FHIR-to-OMOP ETL job."
  type        = number
  default     = 2
}
