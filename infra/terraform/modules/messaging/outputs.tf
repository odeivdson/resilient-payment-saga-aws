output "sns_topic_arn" {
  value = aws_sns_topic.order_events.arn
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
