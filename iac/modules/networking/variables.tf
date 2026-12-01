variable "name_prefix" {
  description = "Resource naming prefix (<project>-<env>)."
  type        = string
}

variable "aws_region" {
  description = "AWS region used to deterministically pin availability zones."
  type        = string
}

variable "vpc_cidr" {
  description = "IPv4 CIDR block for the private VPC."
  type        = string
}
