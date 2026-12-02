output "healthlake_data_access_role_name" {
  description = "Name of the HealthLake S3 import/export IAM role."
  value       = aws_iam_role.healthlake_data_access.name
}

output "healthlake_data_access_role_arn" {
  description = "ARN of the HealthLake S3 import/export IAM role."
  value       = aws_iam_role.healthlake_data_access.arn
}

output "glue_etl_role_name" {
  description = "Name of the Glue ETL execution IAM role."
  value       = aws_iam_role.glue_etl.name
}

output "glue_etl_role_arn" {
  description = "ARN of the Glue ETL execution IAM role."
  value       = aws_iam_role.glue_etl.arn
}
