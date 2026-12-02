terraform {
  required_version = ">= 1.10.0, < 2.0.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.90"
    }
  }

  # Remote S3 backend (`backend "s3" {}`) is injected at CI deploy time by
  # `.github/workflows/deploy-aws.yml` so local runs and `lstk tf test` default
  # cleanly to local ephemeral state without touching AWS S3.
}
