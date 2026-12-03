# --- HealthLake Import/Export Service Role ---

data "aws_iam_policy_document" "healthlake_assume_role" {
  statement {
    sid     = "HealthLakeAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["healthlake.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.account_id]
    }
  }
}

resource "aws_iam_role" "healthlake_data_access" {
  name               = "${var.name_prefix}-healthlake-data-access"
  assume_role_policy = data.aws_iam_policy_document.healthlake_assume_role.json
}

data "aws_iam_policy_document" "healthlake_s3_access" {
  statement {
    sid    = "RawFhirReadBucket"
    effect = "Allow"
    actions = [
      "s3:GetBucketLocation",
      "s3:ListBucket",
    ]
    resources = [var.raw_fhir_bucket_arn]
  }

  statement {
    sid    = "RawFhirReadObjects"
    effect = "Allow"
    actions = [
      "s3:GetObject",
    ]
    resources = ["${var.raw_fhir_bucket_arn}/*"]
  }

  statement {
    sid    = "HealthLakeExportBucket"
    effect = "Allow"
    actions = [
      "s3:GetBucketLocation",
      "s3:ListBucket",
    ]
    resources = [var.healthlake_export_bucket_arn]
  }

  statement {
    sid    = "HealthLakeExportWriteObjects"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:GetObject",
    ]
    resources = ["${var.healthlake_export_bucket_arn}/*"]
  }
}

resource "aws_iam_policy" "healthlake_s3_access" {
  name        = "${var.name_prefix}-healthlake-s3-access"
  description = "Least-privilege S3 import/export permissions for AWS HealthLake."
  policy      = data.aws_iam_policy_document.healthlake_s3_access.json
}

resource "aws_iam_role_policy_attachment" "healthlake_s3_access" {
  role       = aws_iam_role.healthlake_data_access.name
  policy_arn = aws_iam_policy.healthlake_s3_access.arn
}

# --- AWS Glue ETL Execution Role ---

data "aws_iam_policy_document" "glue_assume_role" {
  statement {
    sid     = "GlueAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.account_id]
    }
  }
}

resource "aws_iam_role" "glue_etl" {
  name               = "${var.name_prefix}-glue-etl"
  assume_role_policy = data.aws_iam_policy_document.glue_assume_role.json
}

data "aws_iam_policy_document" "glue_etl_access" {
  statement {
    sid    = "HealthLakeExportReadBucket"
    effect = "Allow"
    actions = [
      "s3:GetBucketLocation",
      "s3:ListBucket",
    ]
    resources = [var.healthlake_export_bucket_arn]
  }

  statement {
    sid    = "HealthLakeExportReadObjects"
    effect = "Allow"
    actions = [
      "s3:GetObject",
    ]
    resources = ["${var.healthlake_export_bucket_arn}/*"]
  }

  statement {
    sid    = "GlueAssetsBucket"
    effect = "Allow"
    actions = [
      "s3:GetBucketLocation",
      "s3:ListBucket",
    ]
    resources = [var.glue_assets_bucket_arn]
  }

  statement {
    sid    = "GlueAssetsReadWriteObjects"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
    ]
    resources = ["${var.glue_assets_bucket_arn}/*"]
  }

  statement {
    sid    = "GlueCatalogAccess"
    effect = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:GetDatabases",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartition",
      "glue:GetPartitions",
      "glue:CreateTable",
      "glue:UpdateTable",
    ]
    resources = [
      "arn:aws:glue:${var.aws_region}:${var.account_id}:catalog",
      "arn:aws:glue:${var.aws_region}:${var.account_id}:database/${var.glue_catalog_database_name}",
      "arn:aws:glue:${var.aws_region}:${var.account_id}:table/${var.glue_catalog_database_name}/*",
    ]
  }

  statement {
    sid    = "GlueCloudWatchLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = [
      "arn:aws:logs:${var.aws_region}:${var.account_id}:log-group:/aws-glue/*:*",
    ]
  }

  statement {
    sid    = "GlueConnectionLookup"
    effect = "Allow"
    actions = [
      "glue:GetConnection",
    ]
    resources = [
      "arn:aws:glue:${var.aws_region}:${var.account_id}:catalog",
      "arn:aws:glue:${var.aws_region}:${var.account_id}:connection/${var.name_prefix}-*",
    ]
  }

  statement {
    sid    = "GlueVpcDescribe"
    effect = "Allow"
    actions = [
      "ec2:DescribeVpcEndpoints",
      "ec2:DescribeRouteTables",
      "ec2:DescribeNetworkInterfaces",
      "ec2:DescribeSecurityGroups",
      "ec2:DescribeSubnets",
    ]
    # These EC2 Describe* APIs do not support resource-level ARN scoping in AWS IAM.
    resources = ["*"]
  }

  statement {
    sid    = "GlueVpcDescribeAttribute"
    effect = "Allow"
    actions = [
      "ec2:DescribeVpcAttribute",
    ]
    resources = [
      "arn:aws:ec2:${var.aws_region}:${var.account_id}:vpc/*",
    ]
  }

  statement {
    sid    = "GlueVpcEniLifecycle"
    effect = "Allow"
    actions = [
      "ec2:CreateNetworkInterface",
      "ec2:DeleteNetworkInterface",
    ]
    resources = [
      "arn:aws:ec2:${var.aws_region}:${var.account_id}:network-interface/*",
      "arn:aws:ec2:${var.aws_region}:${var.account_id}:subnet/*",
      "arn:aws:ec2:${var.aws_region}:${var.account_id}:security-group/*",
    ]
  }

  statement {
    sid    = "GlueVpcEniTagging"
    effect = "Allow"
    actions = [
      "ec2:CreateTags",
      "ec2:DeleteTags",
    ]
    resources = [
      "arn:aws:ec2:${var.aws_region}:${var.account_id}:network-interface/*",
      "arn:aws:ec2:${var.aws_region}:${var.account_id}:security-group/*",
      "arn:aws:ec2:${var.aws_region}:${var.account_id}:instance/*",
    ]

    condition {
      test     = "ForAllValues:StringEquals"
      variable = "aws:TagKeys"
      values   = ["aws-glue-service-resource"]
    }
  }

  dynamic "statement" {
    for_each = var.aurora_master_secret_arn != "" ? [var.aurora_master_secret_arn] : []
    content {
      sid       = "AuroraMasterSecretRead"
      effect    = "Allow"
      actions   = ["secretsmanager:GetSecretValue"]
      resources = [statement.value]
    }
  }
}

resource "aws_iam_policy" "glue_etl_access" {
  name        = "${var.name_prefix}-glue-etl-access"
  description = "Least-privilege S3, Glue Catalog, and CloudWatch Logs permissions for FHIR-to-OMOP Glue ETL."
  policy      = data.aws_iam_policy_document.glue_etl_access.json
}

resource "aws_iam_role_policy_attachment" "glue_etl_access" {
  role       = aws_iam_role.glue_etl.name
  policy_arn = aws_iam_policy.glue_etl_access.arn
}
