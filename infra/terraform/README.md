# Terraform Infrastructure (`infra/terraform`)

Modular AWS Infrastructure-as-Code for `resilient-payment-saga-aws`, aligned with **AWS Solutions Architect – Associate (SAA-C03)** and **FinOps** best practices.

## Modules

- **`modules/messaging`:** Amazon SNS topic (`order-events`), Amazon SQS queue (`payment-processing-queue`) with `RedrivePolicy`, SQS Dead-Letter Queue (`payment-processing-dlq`), least-privilege SQS queue policy (`aws:SourceArn` condition), and CloudWatch Alarm on DLQ depth.
- **`modules/iam`:** Least-privilege IAM roles and policies for `OutboxRelay` (`sns:Publish` only on the topic ARN) and `PaymentWorker` (`sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:GetQueueAttributes` only on the queue ARN).
- **`modules/data`:** Amazon RDS PostgreSQL 16 (`db.t4g.micro` Graviton, encrypted storage, `enable_multi_az` FinOps toggle).

## Validation

```powershell
cd infra/terraform
terraform init -backend=false
terraform fmt -check -recursive
terraform validate
```
