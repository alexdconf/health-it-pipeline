variable "name_prefix" {
  description = "Resource naming prefix (<project>-<env>)."
  type        = string
}

variable "vpc_cidr" {
  description = "IPv4 CIDR block for the private VPC."
  type        = string
}
