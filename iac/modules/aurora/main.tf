resource "aws_rds_cluster" "omop" {
  # checkov:skip=CKV_AWS_139:Deletion protection is enabled for prod and disabled for ephemeral dev/staging to avoid idle AWS costs
  # checkov:skip=CKV_AWS_324:CloudWatch postgresql logs are exported; enhanced audit/KMS parameter group hardening deferred to Phase 6 (HIPAA hardening)
  # checkov:skip=CKV_AWS_327:Deferred to Phase 6 (HIPAA hardening) — Aurora cluster KMS CMK encryption
  # checkov:skip=CKV2_AWS_8:AWS Backup vault integration deferred to Phase 6 (HIPAA hardening)
  # checkov:skip=CKV2_AWS_27:RDS query logging parameter group deferred to Phase 6 (HIPAA hardening)
  # checkov:skip=CKV_AWS_313:Master password is managed via Secrets Manager; KMS CMK for Secrets Manager & Aurora storage deferred to Phase 6 (HIPAA hardening)
  cluster_identifier                  = "${var.name_prefix}-omop-aurora"
  engine                              = "aurora-postgresql"
  engine_version                      = var.engine_version
  database_name                       = var.database_name
  master_username                     = var.master_username
  manage_master_user_password         = true
  db_subnet_group_name                = var.db_subnet_group_name
  vpc_security_group_ids              = [var.aurora_security_group_id]
  storage_encrypted                   = true
  iam_database_authentication_enabled = true
  backup_retention_period             = 7
  copy_tags_to_snapshot               = true
  deletion_protection                 = var.environment == "prod"
  skip_final_snapshot                 = var.environment != "prod"
  final_snapshot_identifier           = var.environment == "prod" ? "${var.name_prefix}-omop-final" : null
  enabled_cloudwatch_logs_exports     = ["postgresql"]
}

resource "aws_rds_cluster_instance" "omop_writer" {
  # checkov:skip=CKV_AWS_118:Enhanced Monitoring IAM role deferred to Phase 6 (HIPAA hardening)
  # checkov:skip=CKV_AWS_354:Performance Insights KMS CMK deferred to Phase 6 (HIPAA hardening)
  identifier                   = "${var.name_prefix}-omop-aurora-1"
  cluster_identifier           = aws_rds_cluster.omop.id
  instance_class               = var.instance_class
  engine                       = aws_rds_cluster.omop.engine
  engine_version               = aws_rds_cluster.omop.engine_version
  publicly_accessible          = false
  auto_minor_version_upgrade   = true
  performance_insights_enabled = true
}
