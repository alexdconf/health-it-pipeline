data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

locals {
  name_prefix = "${var.project_name}-${var.environment}"
  account_id  = data.aws_caller_identity.current.account_id
  region      = data.aws_region.current.name
}

module "storage" {
  source = "./modules/storage"

  name_prefix   = local.name_prefix
  account_id    = local.account_id
  force_destroy = var.environment != "prod"
}

module "iam" {
  source = "./modules/iam"

  name_prefix                  = local.name_prefix
  account_id                   = local.account_id
  aws_region                   = local.region
  raw_fhir_bucket_arn          = module.storage.raw_fhir_bucket_arn
  healthlake_export_bucket_arn = module.storage.healthlake_export_bucket_arn
  glue_assets_bucket_arn       = module.storage.glue_assets_bucket_arn
  glue_catalog_database_name   = "omop_cdm_v54"
  aurora_master_secret_arn     = var.enable_aws_only_resources ? module.aurora[0].master_user_secret_arn : ""
}

module "networking" {
  count  = var.enable_aws_only_resources ? 1 : 0
  source = "./modules/networking"

  name_prefix = local.name_prefix
  vpc_cidr    = var.vpc_cidr
}

module "healthlake" {
  count  = var.enable_aws_only_resources ? 1 : 0
  source = "./modules/healthlake"

  name_prefix = local.name_prefix
}

module "glue" {
  count  = var.enable_aws_only_resources ? 1 : 0
  source = "./modules/glue"

  name_prefix              = local.name_prefix
  glue_role_arn            = module.iam.glue_etl_role_arn
  glue_assets_bucket       = module.storage.glue_assets_bucket_name
  healthlake_export_bucket = module.storage.healthlake_export_bucket_name
  glue_version             = var.glue_version
  glue_worker_type         = var.glue_worker_type
  glue_number_of_workers   = var.glue_number_of_workers
  catalog_database_name    = "omop_cdm_v54"
  private_subnet_id        = module.networking[0].private_subnet_ids[0]
  subnet_availability_zone = module.networking[0].private_subnet_availability_zones[0]
  glue_security_group_id   = module.networking[0].glue_security_group_id
  aurora_cluster_endpoint  = module.aurora[0].cluster_endpoint
  aurora_database_name     = module.aurora[0].database_name
  aurora_master_secret_arn = module.aurora[0].master_user_secret_arn
}

module "aurora" {
  count  = var.enable_aws_only_resources ? 1 : 0
  source = "./modules/aurora"

  name_prefix              = local.name_prefix
  environment              = var.environment
  engine_version           = var.aurora_engine_version
  instance_class           = var.aurora_instance_class
  database_name            = var.aurora_database_name
  master_username          = var.aurora_master_username
  db_subnet_group_name     = module.networking[0].db_subnet_group_name
  aurora_security_group_id = module.networking[0].aurora_security_group_id
}
