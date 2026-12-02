variable "name_prefix" {
  description = "Resource naming prefix (<project>-<env>)."
  type        = string
}

variable "environment" {
  description = "Deployment environment name (dev, staging, prod)."
  type        = string
}

variable "engine_version" {
  description = "Aurora PostgreSQL engine version."
  type        = string
}

variable "instance_class" {
  description = "Aurora PostgreSQL DB instance class."
  type        = string
}

variable "database_name" {
  description = "Initial PostgreSQL database name for OMOP CDM v5.4."
  type        = string
}

variable "master_username" {
  description = "Master username for Aurora PostgreSQL."
  type        = string
}

variable "db_subnet_group_name" {
  description = "DB subnet group name placing Aurora in private subnets."
  type        = string
}

variable "aurora_security_group_id" {
  description = "Security group ID restricting Aurora PostgreSQL ingress."
  type        = string
}
