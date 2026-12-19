data "aws_caller_identity" "current" {}

data "aws_iam_policy_document" "sns_kms_policy" {
  statement {
    sid    = "AllowAccountRootAdmin"
    effect = "Allow"
    actions = [
      "kms:*"
    ]
    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"]
    }
    resources = ["*"]
  }

  statement {
    sid    = "AllowSNSUseOfKey"
    effect = "Allow"
    actions = [
      "kms:GenerateDataKey*",
      "kms:Decrypt"
    ]
    principals {
      type        = "Service"
      identifiers = ["sns.amazonaws.com"]
    }
    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_kms_key" "sns" {
  description             = "Customer-managed KMS key for ${var.name_prefix} SNS topic encryption."
  deletion_window_in_days = 7
  enable_key_rotation     = true
  policy                  = data.aws_iam_policy_document.sns_kms_policy.json
}

resource "aws_sns_topic" "order_events" {
  name              = "${var.name_prefix}-order-events"
  kms_master_key_id = aws_kms_key.sns.arn
}

resource "aws_sqs_queue" "payment_dlq" {
  name                      = "${var.name_prefix}-payment-processing-dlq"
  message_retention_seconds = 1209600 # 14 days
  sqs_managed_sse_enabled   = true
}

resource "aws_sqs_queue" "payment_queue" {
  name                       = "${var.name_prefix}-payment-processing-queue"
  visibility_timeout_seconds = 30
  message_retention_seconds  = 345600 # 4 days
  sqs_managed_sse_enabled    = true

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.payment_dlq.arn
    maxReceiveCount     = var.dlq_max_receive_count
  })
}

data "aws_iam_policy_document" "allow_sns_to_sqs" {
  statement {
    sid     = "AllowSNSPublishToPaymentQueue"
    effect  = "Allow"
    actions = ["sqs:SendMessage"]

    principals {
      type        = "Service"
      identifiers = ["sns.amazonaws.com"]
    }

    resources = [aws_sqs_queue.payment_queue.arn]

    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [aws_sns_topic.order_events.arn]
    }
  }
}

resource "aws_sqs_queue_policy" "allow_sns" {
  queue_url = aws_sqs_queue.payment_queue.id
  policy    = data.aws_iam_policy_document.allow_sns_to_sqs.json
}

resource "aws_sns_topic_subscription" "payment_queue" {
  topic_arn            = aws_sns_topic.order_events.arn
  protocol             = "sqs"
  endpoint             = aws_sqs_queue.payment_queue.arn
  raw_message_delivery = true
}

resource "aws_sns_topic" "dlq_alerts" {
  name              = "${var.name_prefix}-dlq-alerts"
  kms_master_key_id = aws_kms_key.sns.arn
}

resource "aws_cloudwatch_metric_alarm" "dlq_not_empty" {
  alarm_name          = "${var.name_prefix}-payment-dlq-messages-visible"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "ApproximateNumberOfMessagesVisible"
  namespace           = "AWS/SQS"
  period              = 60
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Triggers when poison-pill messages arrive in the payment DLQ."
  alarm_actions       = [aws_sns_topic.dlq_alerts.arn]
  ok_actions          = [aws_sns_topic.dlq_alerts.arn]

  dimensions = {
    QueueName = aws_sqs_queue.payment_dlq.name
  }
}
