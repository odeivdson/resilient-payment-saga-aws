output "outbox_relay_role_arn" {
  value = aws_iam_role.outbox_relay.arn
}

output "payment_worker_role_arn" {
  value = aws_iam_role.payment_worker.arn
}
