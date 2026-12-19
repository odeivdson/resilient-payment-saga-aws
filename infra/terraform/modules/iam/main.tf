data "aws_caller_identity" "current" {}

data "aws_iam_policy_document" "ecs_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_iam_role" "outbox_relay" {
  name               = "${var.name_prefix}-outbox-relay-role"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume_role.json
}

data "aws_iam_policy_document" "outbox_relay_policy" {
  statement {
    sid       = "PublishOrderEventsOnly"
    effect    = "Allow"
    actions   = ["sns:Publish"]
    resources = [var.sns_topic_arn]
  }

  statement {
    sid    = "EncryptOrderEventsWithCMK"
    effect = "Allow"
    actions = [
      "kms:GenerateDataKey",
      "kms:Decrypt",
    ]
    resources = [var.sns_kms_key_arn]
  }
}

resource "aws_iam_role_policy" "outbox_relay" {
  name   = "${var.name_prefix}-outbox-relay-policy"
  role   = aws_iam_role.outbox_relay.id
  policy = data.aws_iam_policy_document.outbox_relay_policy.json
}

resource "aws_iam_role" "payment_worker" {
  name               = "${var.name_prefix}-payment-worker-role"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume_role.json
}

data "aws_iam_policy_document" "payment_worker_policy" {
  statement {
    sid    = "ConsumePaymentQueueOnly"
    effect = "Allow"
    actions = [
      "sqs:ReceiveMessage",
      "sqs:DeleteMessage",
      "sqs:ChangeMessageVisibility",
      "sqs:GetQueueAttributes",
    ]
    resources = [var.sqs_queue_arn]
  }
}

resource "aws_iam_role_policy" "payment_worker" {
  name   = "${var.name_prefix}-payment-worker-policy"
  role   = aws_iam_role.payment_worker.id
  policy = data.aws_iam_policy_document.payment_worker_policy.json
}
