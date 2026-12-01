output "raw_fhir_bucket_name" {
  description = "Name of the raw FHIR R4 landing S3 bucket."
  value       = aws_s3_bucket.this["raw_fhir"].bucket
}

output "raw_fhir_bucket_arn" {
  description = "ARN of the raw FHIR R4 landing S3 bucket."
  value       = aws_s3_bucket.this["raw_fhir"].arn
}

output "healthlake_export_bucket_name" {
  description = "Name of the HealthLake bulk export S3 bucket."
  value       = aws_s3_bucket.this["healthlake_export"].bucket
}

output "healthlake_export_bucket_arn" {
  description = "ARN of the HealthLake bulk export S3 bucket."
  value       = aws_s3_bucket.this["healthlake_export"].arn
}

output "glue_assets_bucket_name" {
  description = "Name of the Glue scripts and staging S3 bucket."
  value       = aws_s3_bucket.this["glue_assets"].bucket
}

output "glue_assets_bucket_arn" {
  description = "ARN of the Glue scripts and staging S3 bucket."
  value       = aws_s3_bucket.this["glue_assets"].arn
}

output "public_access_blocks" {
  description = "Map of bucket keys to their public access block configurations."
  value = {
    for k, v in aws_s3_bucket_public_access_block.this : k => {
      block_public_acls       = v.block_public_acls
      block_public_policy     = v.block_public_policy
      ignore_public_acls      = v.ignore_public_acls
      restrict_public_buckets = v.restrict_public_buckets
    }
  }
}

output "versioning_statuses" {
  description = "Map of bucket keys to their versioning statuses."
  value = {
    for k, v in aws_s3_bucket_versioning.this : k => v.versioning_configuration[0].status
  }
}
