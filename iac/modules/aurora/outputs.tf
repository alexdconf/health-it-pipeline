output "cluster_endpoint" {
  description = "Writer endpoint of the Aurora PostgreSQL cluster."
  value       = aws_rds_cluster.omop.endpoint
}

output "cluster_reader_endpoint" {
  description = "Reader endpoint of the Aurora PostgreSQL cluster."
  value       = aws_rds_cluster.omop.reader_endpoint
}

output "cluster_arn" {
  description = "ARN of the Aurora PostgreSQL cluster."
  value       = aws_rds_cluster.omop.arn
}

output "database_name" {
  description = "Database name provisioned on the Aurora PostgreSQL cluster."
  value       = aws_rds_cluster.omop.database_name
}

output "master_user_secret_arn" {
  description = "ARN of the AWS Secrets Manager secret storing the Aurora master user credentials."
  value       = aws_rds_cluster.omop.master_user_secret[0].secret_arn
}
