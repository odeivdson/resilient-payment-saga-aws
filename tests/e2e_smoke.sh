#!/usr/bin/env bash
set -euo pipefail

API_BASE_URL="${API_BASE_URL:-http://localhost:8080}"
LOCALSTACK_URL="${LOCALSTACK_URL:-http://localhost:4566}"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"

new_uuid() {
  if command -v uuidgen >/dev/null 2>&1; then
    uuidgen | tr '[:upper:]' '[:lower:]'
  elif [ -r /proc/sys/kernel/random/uuid ]; then
    cat /proc/sys/kernel/random/uuid
  else
    python3 -c 'import uuid; print(uuid.uuid4())'
  fi
}

echo "[1/7] Checking OrderApi /health and /health/ready..."
health_resp=$(curl -sf "${API_BASE_URL}/health")
echo "$health_resp" | grep -q '"healthy"' || { echo "OrderApi healthcheck failed: $health_resp"; exit 1; }
ready_resp=$(curl -sf "${API_BASE_URL}/health/ready")
echo "$ready_resp" | grep -q '"ready"' || { echo "OrderApi readiness check failed: $ready_resp"; exit 1; }
echo "  OK: order-api is healthy and ready"

echo "[2/7] Verifying 400 on missing Idempotency-Key and 404 on unknown order..."
missing_key_code=$(curl -sS -o /dev/null -w "%{http_code}" \
  -X POST "${API_BASE_URL}/api/v1/orders" \
  -H "Content-Type: application/json" \
  -d "{\"customerId\":\"$(new_uuid)\",\"amount\":10.00,\"currency\":\"USD\"}")
[ "$missing_key_code" = "400" ] || { echo "Expected 400 without Idempotency-Key, got $missing_key_code"; exit 1; }

not_found_code=$(curl -sS -o /dev/null -w "%{http_code}" "${API_BASE_URL}/api/v1/orders/$(new_uuid)")
[ "$not_found_code" = "404" ] || { echo "Expected 404 for unknown order, got $not_found_code"; exit 1; }
echo "  OK: Boundary checks returned 400 and 404"

CUSTOMER_ID=$(new_uuid)
IDEMP_KEY="e2e-happy-$(new_uuid | cut -c1-12)"
CORR_ID=$(new_uuid)
BODY="{\"customerId\":\"${CUSTOMER_ID}\",\"amount\":125.50,\"currency\":\"CAD\"}"

echo "[3/7] Creating order (happy path -> Outbox -> SNS -> SQS -> PaymentWorker -> PAID)..."
headers_file=$(mktemp)
body_file=$(mktemp)
trap 'rm -f "$headers_file" "$body_file"' EXIT

status_code=$(curl -sS -D "$headers_file" -o "$body_file" -w "%{http_code}" \
  -X POST "${API_BASE_URL}/api/v1/orders" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: ${IDEMP_KEY}" \
  -H "X-Correlation-Id: ${CORR_ID}" \
  -d "$BODY")

[ "$status_code" = "202" ] || { echo "Expected 202, got $status_code"; cat "$body_file"; exit 1; }
grep -qi "X-Idempotency-Replayed: false" "$headers_file" || { echo "Expected X-Idempotency-Replayed: false"; exit 1; }

ORDER_ID=$(sed -n 's/.*"orderId":"\([^"]*\)".*/\1/p' "$body_file")
[ -n "$ORDER_ID" ] || { echo "Could not extract orderId"; exit 1; }
echo "  Created OrderId=${ORDER_ID} Status=PENDING"

paid=false
for _ in $(seq 1 30); do
  sleep 1
  order_json=$(curl -sf "${API_BASE_URL}/api/v1/orders/${ORDER_ID}")
  if echo "$order_json" | grep -q '"status":"PAID"'; then
    paid=true
    break
  fi
done
[ "$paid" = true ] || { echo "Order ${ORDER_ID} did not transition to PAID within 30s"; exit 1; }
echo "  OK: Order ${ORDER_ID} transitioned to PAID"

echo "[4/7] Verifying idempotent replay..."
replay_code=$(curl -sS -D "$headers_file" -o "$body_file" -w "%{http_code}" \
  -X POST "${API_BASE_URL}/api/v1/orders" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: ${IDEMP_KEY}" \
  -H "X-Correlation-Id: ${CORR_ID}" \
  -d "$BODY")

[ "$replay_code" = "202" ] || { echo "Expected 202 on replay, got $replay_code"; exit 1; }
grep -qi "X-Idempotency-Replayed: true" "$headers_file" || { echo "Expected X-Idempotency-Replayed: true"; exit 1; }
echo "  OK: Idempotent replay served with X-Idempotency-Replayed=true"

echo "[5/7] Verifying idempotency conflict (422 ProblemDetails)..."
conflict_body_file=$(mktemp)
conflict_code=$(curl -sS -o "$conflict_body_file" -w "%{http_code}" \
  -X POST "${API_BASE_URL}/api/v1/orders" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: ${IDEMP_KEY}" \
  -d "{\"customerId\":\"${CUSTOMER_ID}\",\"amount\":999.00,\"currency\":\"CAD\"}")

[ "$conflict_code" = "422" ] || { echo "Expected 422, got $conflict_code"; rm -f "$conflict_body_file"; exit 1; }
grep -q '"errorCode":"idempotency_conflict"' "$conflict_body_file" || { echo "Expected ProblemDetails errorCode=idempotency_conflict"; cat "$conflict_body_file"; rm -f "$conflict_body_file"; exit 1; }
rm -f "$conflict_body_file"
echo "  OK: Payload mismatch rejected with 422 ProblemDetails"

echo "[6/7] Triggering poison pill (amount=666.66) and verifying FAILED state + SQS DLQ routing..."
POISON_KEY="e2e-poison-$(new_uuid | cut -c1-12)"
poison_code=$(curl -sS -o "$body_file" -w "%{http_code}" \
  -X POST "${API_BASE_URL}/api/v1/orders" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: ${POISON_KEY}" \
  -d "{\"customerId\":\"${CUSTOMER_ID}\",\"amount\":666.66,\"currency\":\"USD\"}")

[ "$poison_code" = "202" ] || { echo "Expected 202 for poison order, got $poison_code"; exit 1; }
POISON_ORDER_ID=$(sed -n 's/.*"orderId":"\([^"]*\)".*/\1/p' "$body_file")

DLQ_URL="${LOCALSTACK_URL}/000000000000/payment-processing-dlq"
dlq_found=false
for _ in $(seq 1 35); do
  sleep 1
  msg_json=$(aws --endpoint-url="$LOCALSTACK_URL" --region "$AWS_DEFAULT_REGION" sqs receive-message --queue-url "$DLQ_URL" --max-number-of-messages 5 2>/dev/null || true)
  if echo "$msg_json" | grep -q "$POISON_ORDER_ID"; then
    dlq_found=true
    break
  fi
done
[ "$dlq_found" = true ] || { echo "Poison pill order ${POISON_ORDER_ID} was not routed to DLQ within 35s"; exit 1; }
echo "  OK: Poison pill order ${POISON_ORDER_ID} isolated into payment-processing-dlq!"

echo "[7/7] Verifying poison pill order transitioned to FAILED..."
poison_order_json=$(curl -sf "${API_BASE_URL}/api/v1/orders/${POISON_ORDER_ID}")
echo "$poison_order_json" | grep -q '"status":"FAILED"' || { echo "Expected poison pill order status FAILED, got: $poison_order_json"; exit 1; }
echo "  OK: Poison pill order ${POISON_ORDER_ID} marked FAILED"
echo "ALL E2E CHECKS PASSED!"
