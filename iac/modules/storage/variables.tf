variable "name_prefix" {
  description = "Resource naming prefix (<project>-<env>)."
  type        = string
}

variable "account_id" {
  description = "AWS account ID appended to bucket names for global uniqueness."
  type        = string
}
