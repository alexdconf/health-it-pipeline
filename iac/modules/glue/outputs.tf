output "catalog_database_name" {
  description = "Name of the OMOP CDM v5.4 Glue Data Catalog database."
  value       = aws_glue_catalog_database.omop.name
}

output "job_name" {
  description = "Name of the FHIR-to-OMOP Glue PySpark ETL job."
  value       = aws_glue_job.fhir_to_omop.name
}

output "job_arn" {
  description = "ARN of the FHIR-to-OMOP Glue PySpark ETL job."
  value       = aws_glue_job.fhir_to_omop.arn
}

output "connection_name" {
  description = "Name of the private VPC Glue connection to Aurora PostgreSQL."
  value       = aws_glue_connection.aurora_omop.name
}
