locals {
  name_prefix = "${var.project_name}-${var.environment}"
}

module "messaging" {
  source = "./modules/messaging"

  name_prefix           = local.name_prefix
  dlq_max_receive_count = var.dlq_max_receive_count
}

module "iam" {
  source = "./modules/iam"

  name_prefix   = local.name_prefix
  sns_topic_arn = module.messaging.sns_topic_arn
  sqs_queue_arn = module.messaging.payment_queue_arn
}

module "data" {
  source = "./modules/data"

  name_prefix     = local.name_prefix
  enable_multi_az = var.enable_multi_az
  db_username     = var.db_username
  db_password     = var.db_password
}
