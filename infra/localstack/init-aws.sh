#!/usr/bin/env bash
set -euo pipefail

echo "[localstack-init] Provisioning SNS topic, SQS queue, and DLQ..."

DLQ_URL=$(awslocal sqs create-queue \
  --queue-name payment-processing-dlq \
  --query 'QueueUrl' --output text)

DLQ_ARN=$(awslocal sqs get-queue-attributes \
  --queue-url "$DLQ_URL" \
  --attribute-names QueueArn \
  --query 'Attributes.QueueArn' --output text)

cat <<EOF > /tmp/queue-attrs.json
{
  "VisibilityTimeout": "5",
  "RedrivePolicy": "{\"deadLetterTargetArn\":\"${DLQ_ARN}\",\"maxReceiveCount\":\"3\"}"
}
EOF

QUEUE_URL=$(awslocal sqs create-queue \
  --queue-name payment-processing-queue \
  --attributes file:///tmp/queue-attrs.json \
  --query 'QueueUrl' --output text)

QUEUE_ARN=$(awslocal sqs get-queue-attributes \
  --queue-url "$QUEUE_URL" \
  --attribute-names QueueArn \
  --query 'Attributes.QueueArn' --output text)

TOPIC_ARN=$(awslocal sns create-topic \
  --name order-events \
  --query 'TopicArn' --output text)

awslocal sns subscribe \
  --topic-arn "$TOPIC_ARN" \
  --protocol sqs \
  --notification-endpoint "$QUEUE_ARN" \
  --attributes RawMessageDelivery=true >/dev/null

echo "[localstack-init] Provisioned:"
echo "  Topic ARN : $TOPIC_ARN"
echo "  Queue URL : $QUEUE_URL"
echo "  DLQ URL   : $DLQ_URL"
