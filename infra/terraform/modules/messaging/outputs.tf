output "sns_topic_arn" {
  value = aws_sns_topic.order_events.arn
}

output "sns_kms_key_arn" {
  value = aws_kms_key.sns.arn
}

output "dlq_alerts_topic_arn" {
  value = aws_sns_topic.dlq_alerts.arn
}

output "payment_queue_arn" {
  value = aws_sqs_queue.payment_queue.arn
}

output "payment_queue_url" {
  value = aws_sqs_queue.payment_queue.url
}

output "payment_dlq_url" {
  value = aws_sqs_queue.payment_dlq.url
}
