variables {
  project_name              = "health-it-pipeline"
  environment               = "dev"
  aws_region                = "us-east-1"
  enable_aws_only_resources = false
  allowed_account_ids       = ["000000000000"]
}

run "localstack_storage_and_iam" {
  command = apply

  assert {
    condition     = output.raw_fhir_bucket_name == "health-it-pipeline-dev-raw-fhir-000000000000"
    error_message = "Expected raw FHIR bucket name to match LocalStack convention."
  }

  assert {
    condition     = output.healthlake_export_bucket_name == "health-it-pipeline-dev-healthlake-export-000000000000"
    error_message = "Expected HealthLake export bucket name to match LocalStack convention."
  }

  assert {
    condition     = output.glue_assets_bucket_name == "health-it-pipeline-dev-glue-assets-000000000000"
    error_message = "Expected Glue assets bucket name to match LocalStack convention."
  }

  assert {
    condition = alltrue([
      for _, pab in module.storage.public_access_blocks :
      pab.block_public_acls && pab.block_public_policy && pab.ignore_public_acls && pab.restrict_public_buckets
    ])
    error_message = "All three S3 buckets must enforce all four public access block flags."
  }

  assert {
    condition = alltrue([
      for _, status in module.storage.versioning_statuses :
      status == "Enabled"
    ])
    error_message = "All three S3 buckets must have versioning enabled."
  }

  assert {
    condition     = output.healthlake_data_access_role_name == "health-it-pipeline-dev-healthlake-data-access"
    error_message = "Expected HealthLake data access IAM role name to match."
  }

  assert {
    condition     = can(regex("^arn:aws:iam::000000000000:role/health-it-pipeline-dev-healthlake-data-access$", output.healthlake_data_access_role_arn))
    error_message = "Expected HealthLake data access IAM role ARN in LocalStack account 000000000000."
  }

  assert {
    condition     = output.glue_etl_role_name == "health-it-pipeline-dev-glue-etl"
    error_message = "Expected Glue ETL IAM role name to match."
  }

  assert {
    condition     = can(regex("^arn:aws:iam::000000000000:role/health-it-pipeline-dev-glue-etl$", output.glue_etl_role_arn))
    error_message = "Expected Glue ETL IAM role ARN in LocalStack account 000000000000."
  }

  assert {
    condition     = output.vpc_id == null && output.healthlake_datastore_id == null && output.glue_job_name == null && output.aurora_cluster_endpoint == null
    error_message = "AWS-only module outputs must be null when enable_aws_only_resources = false."
  }
}
