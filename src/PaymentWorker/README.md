# PaymentWorker (Go)

The **Asynchronous Payment Processor Worker** for `resilient-payment-saga-aws`. It long-polls **Amazon SQS** for `OrderCreated` events, enforces consumer-side idempotency, transitions orders (`PENDING -> PAID`), and relies on SQS `RedrivePolicy` to isolate poison pills into the **Dead-Letter Queue (DLQ)**.

## Why It Exists

Because SQS Standard guarantees **at-least-once** delivery and best-effort ordering, consumers must handle duplicate deliveries and transient downstream failures safely without double-charging customers or losing events.

## Architecture & Resilience Rules

- **Consumer-Side Idempotency:** Atomically records `processed_messages (message_id PRIMARY KEY)` and conditionally updates `orders SET status = 'PAID' WHERE id = $1 AND status = 'PENDING'`. Duplicate deliveries are acknowledged (deleted from SQS) without re-charging.
- **Retry & DLQ Isolation:**
  - On transient or permanent errors, the worker **does not delete** the SQS message.
  - SQS redelivers after `VisibilityTimeout` expires, and automatically moves poison messages to `payment-processing-dlq` once `maxReceiveCount = 3` is reached.
- **Demo Failure Triggers (for local / integration testing):**
  - `amount == 666.66`: simulates a permanent poison pill (`ErrPoisonPill`), routing the message to the DLQ after 3 attempts.
  - `amount == 503.00`: simulates a transient gateway failure on the first attempt (configurable via `TRANSIENT_FAIL_ONCE=true`), succeeding on retry.
- **Co-located Unit Tests:** `internal/worker/worker_test.go` covers happy path, idempotent duplicates, poison pills, transient errors, malformed JSON, and SNS envelope unwrapping.

## Prerequisites & Configuration

- **Go:** `1.24+` (built/tested with Go `1.27`)
- **Environment Variables:**
  - `POSTGRES_DSN` (default: `postgres://postgres:postgres@localhost:5432/payment_saga?sslmode=disable`)
  - `SQS_QUEUE_URL` (required in runtime, e.g., `http://localhost:4566/000000000000/payment-processing-queue`)
  - `AWS_REGION` (default: `us-east-1`)
  - `AWS_ENDPOINT_URL` (optional; set to `http://localhost:4566` for LocalStack)

## Running & Testing

```powershell
# Run unit tests
cd src/PaymentWorker
go test ./...

# Run locally
go run ./cmd/worker
```
