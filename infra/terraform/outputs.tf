output "sns_topic_arn" {
  description = "ARN of the order-events SNS topic."
  value       = module.messaging.sns_topic_arn
}

output "payment_queue_url" {
  description = "URL of the payment-processing SQS queue."
  value       = module.messaging.payment_queue_url
}

output "payment_dlq_url" {
  description = "URL of the payment-processing Dead-Letter Queue."
  value       = module.messaging.payment_dlq_url
}

output "outbox_relay_role_arn" {
  description = "Least-privilege IAM role ARN for OutboxRelay."
  value       = module.iam.outbox_relay_role_arn
}

output "payment_worker_role_arn" {
  description = "Least-privilege IAM role ARN for PaymentWorker."
  value       = module.iam.payment_worker_role_arn
}
