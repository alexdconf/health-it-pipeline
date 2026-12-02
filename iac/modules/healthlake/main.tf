# AWS HealthLake FHIR R4 datastore provisioned via CloudFormation stack so the
# root configuration stays on the single hashicorp/aws provider (no awscc).
# Note: KMS CMK encryption binding (SseConfiguration) is deferred to Phase 6 (HIPAA hardening).
resource "aws_cloudformation_stack" "healthlake_datastore" {
  # checkov:skip=CKV_AWS_124:Deferred to Phase 6 (HIPAA hardening) — CloudFormation stack SNS event notifications
  name = "${var.name_prefix}-healthlake-fhir"

  template_body = jsonencode({
    AWSTemplateFormatVersion = "2010-09-09"
    Description              = "AWS HealthLake FHIR R4 datastore for ${var.name_prefix}"
    Resources = {
      FHIRDatastore = {
        Type = "AWS::HealthLake::FHIRDatastore"
        Properties = {
          DatastoreName        = "${var.name_prefix}-fhir-r4"
          DatastoreTypeVersion = "R4"
        }
      }
    }
    Outputs = {
      DatastoreId = {
        Description = "AWS HealthLake FHIR R4 Datastore ID"
        Value       = { "Fn::GetAtt" = ["FHIRDatastore", "DatastoreId"] }
      }
      DatastoreArn = {
        Description = "AWS HealthLake FHIR R4 Datastore ARN"
        Value       = { "Fn::GetAtt" = ["FHIRDatastore", "DatastoreArn"] }
      }
      DatastoreEndpoint = {
        Description = "AWS HealthLake FHIR R4 Datastore Endpoint"
        Value       = { "Fn::GetAtt" = ["FHIRDatastore", "DatastoreEndpoint"] }
      }
    }
  })
}
