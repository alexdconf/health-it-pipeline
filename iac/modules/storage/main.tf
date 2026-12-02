locals {
  buckets = {
    raw_fhir          = "${var.name_prefix}-raw-fhir-${var.account_id}"
    healthlake_export = "${var.name_prefix}-healthlake-export-${var.account_id}"
    glue_assets       = "${var.name_prefix}-glue-assets-${var.account_id}"
  }
}

resource "aws_s3_bucket" "this" {
  # checkov:skip=CKV_AWS_144:Cross-region replication is out of scope for single-region dev/validation pipeline
  # checkov:skip=CKV_AWS_145:Deferred to Phase 6 (HIPAA hardening) — KMS CMK encryption
  # checkov:skip=CKV_AWS_18:Deferred to Phase 6 (HIPAA hardening) — S3 server access logging to dedicated audit bucket
  # checkov:skip=CKV2_AWS_62:Event notifications deferred to Phase 4 (EventBridge orchestration)
  for_each = local.buckets

  bucket        = each.value
  force_destroy = var.force_destroy
}

resource "aws_s3_bucket_ownership_controls" "this" {
  for_each = local.buckets

  bucket = aws_s3_bucket.this[each.key].id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "this" {
  for_each = local.buckets

  bucket = aws_s3_bucket.this[each.key].id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "this" {
  for_each = local.buckets

  bucket = aws_s3_bucket.this[each.key].id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  # checkov:skip=CKV_AWS_145:Deferred to Phase 6 (HIPAA hardening) — KMS CMK encryption replaces AES256 baseline
  for_each = local.buckets

  bucket = aws_s3_bucket.this[each.key].id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "this" {
  for_each = local.buckets

  bucket = aws_s3_bucket.this[each.key].id

  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}
