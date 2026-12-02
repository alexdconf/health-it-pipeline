output "datastore_id" {
  description = "ID of the AWS HealthLake FHIR R4 datastore."
  value       = try(aws_cloudformation_stack.healthlake_datastore.outputs["DatastoreId"], null)
}

output "datastore_arn" {
  description = "ARN of the AWS HealthLake FHIR R4 datastore."
  value       = try(aws_cloudformation_stack.healthlake_datastore.outputs["DatastoreArn"], null)
}

output "datastore_endpoint" {
  description = "Endpoint URL of the AWS HealthLake FHIR R4 datastore."
  value       = try(aws_cloudformation_stack.healthlake_datastore.outputs["DatastoreEndpoint"], null)
}
