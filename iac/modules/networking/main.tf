data "aws_availability_zones" "available" {
  # checkov:skip=CKV_AWS_394:Result set is explicitly bounded via slice(..., 0, 2) so new AWS AZs cannot silently expand private subnets
  state = "available"
}

locals {
  availability_zones = slice(data.aws_availability_zones.available.names, 0, 2)
}

resource "aws_vpc" "this" {
  # checkov:skip=CKV2_AWS_11:Deferred to Phase 6 (HIPAA hardening) — VPC flow logging to CloudWatch/S3 audit trail
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = {
    Name = "${var.name_prefix}-vpc"
  }
}

resource "aws_default_security_group" "default" {
  vpc_id = aws_vpc.this.id
}

resource "aws_subnet" "private" {
  count = length(local.availability_zones)

  vpc_id                  = aws_vpc.this.id
  cidr_block              = cidrsubnet(var.vpc_cidr, 8, count.index + 1)
  availability_zone       = local.availability_zones[count.index]
  map_public_ip_on_launch = false

  tags = {
    Name = "${var.name_prefix}-private-${count.index + 1}"
  }
}

resource "aws_db_subnet_group" "aurora" {
  name        = "${var.name_prefix}-aurora-subnets"
  description = "Private subnets for Amazon Aurora PostgreSQL OMOP CDM v5.4 cluster."
  subnet_ids  = aws_subnet.private[*].id

  tags = {
    Name = "${var.name_prefix}-aurora-subnets"
  }
}

resource "aws_security_group" "glue" {
  # checkov:skip=CKV2_AWS_5:Attached cross-module to module.glue[0].aws_glue_connection.aurora_omop; Checkov graph check does not trace conditional count module outputs
  name        = "${var.name_prefix}-glue-sg"
  description = "Security group for AWS Glue ETL ENIs (self-referencing required by AWS Glue)."
  vpc_id      = aws_vpc.this.id

  tags = {
    Name = "${var.name_prefix}-glue-sg"
  }
}

resource "aws_vpc_security_group_ingress_rule" "glue_self" {
  security_group_id            = aws_security_group.glue.id
  description                  = "Allow self-referencing inbound traffic required by AWS Glue Spark executors."
  referenced_security_group_id = aws_security_group.glue.id
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_egress_rule" "glue_self_egress" {
  security_group_id            = aws_security_group.glue.id
  description                  = "Allow self-referencing outbound traffic required by AWS Glue Spark driver/executor RPC."
  referenced_security_group_id = aws_security_group.glue.id
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_egress_rule" "glue_to_aurora" {
  security_group_id            = aws_security_group.glue.id
  description                  = "Allow Glue ETL jobs to connect to Aurora PostgreSQL on port 5432."
  referenced_security_group_id = aws_security_group.aurora.id
  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
}

resource "aws_vpc_security_group_egress_rule" "glue_https" {
  # checkov:skip=CKV_AWS_382:Glue ENIs require outbound HTTPS (443) to reach S3 and AWS service APIs
  security_group_id = aws_security_group.glue.id
  description       = "Allow Glue ETL jobs outbound HTTPS (443) to AWS service endpoints."
  cidr_ipv4         = "0.0.0.0/0"
  from_port         = 443
  to_port           = 443
  ip_protocol       = "tcp"
}

resource "aws_security_group" "aurora" {
  # checkov:skip=CKV2_AWS_5:Attached cross-module to module.aurora[0].aws_rds_cluster.omop via vpc_security_group_ids; Checkov graph check does not trace conditional count module outputs
  name        = "${var.name_prefix}-aurora-sg"
  description = "Least-privilege security group for Aurora PostgreSQL 16 (port 5432 from Glue SG only)."
  vpc_id      = aws_vpc.this.id

  tags = {
    Name = "${var.name_prefix}-aurora-sg"
  }
}

resource "aws_vpc_security_group_ingress_rule" "aurora_from_glue" {
  security_group_id            = aws_security_group.aurora.id
  description                  = "Allow PostgreSQL (5432) inbound strictly from the Glue ETL security group."
  referenced_security_group_id = aws_security_group.glue.id
  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
}
