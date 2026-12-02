variable "name_prefix" {
  description = "Resource naming prefix (<project>-<env>)."
  type        = string
}

variable "account_id" {
  description = "AWS account ID appended to bucket names for global uniqueness."
  type        = string
}

variable "force_destroy" {
  description = "Allow Terraform to destroy non-empty S3 buckets (false by default; disabled for prod)."
  type        = bool
  default     = false
}
