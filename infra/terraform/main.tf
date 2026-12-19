locals {
  name_prefix = "${var.project_name}-${var.environment}"
  is_prod     = var.environment == "prod"
}

module "messaging" {
  source = "./modules/messaging"

  name_prefix           = local.name_prefix
  dlq_max_receive_count = var.dlq_max_receive_count
}

module "iam" {
  source = "./modules/iam"

  name_prefix     = local.name_prefix
  sns_topic_arn   = module.messaging.sns_topic_arn
  sns_kms_key_arn = module.messaging.sns_kms_key_arn
  sqs_queue_arn   = module.messaging.payment_queue_arn
}

module "data" {
  source = "./modules/data"

  name_prefix            = local.name_prefix
  enable_multi_az        = var.enable_multi_az
  deletion_protection    = var.deletion_protection != null ? var.deletion_protection : local.is_prod
  skip_final_snapshot    = var.skip_final_snapshot != null ? var.skip_final_snapshot : !local.is_prod
  db_username            = var.db_username
  db_subnet_group_name   = var.db_subnet_group_name
  vpc_security_group_ids = var.vpc_security_group_ids
}
