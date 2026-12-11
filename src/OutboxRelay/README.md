# OutboxRelay (Go)

The **Transactional Outbox Relay** for `resilient-payment-saga-aws`. It decouples database writes from message broker availability by polling unpublished domain events from PostgreSQL and publishing them to **Amazon SNS**.

## Why It Exists

`OrderApi` writes orders and `outbox_messages` atomically to PostgreSQL. `OutboxRelay` guarantees **at-least-once** event delivery to Amazon SNS without distributed 2PC transactions, using `SELECT ... FOR UPDATE SKIP LOCKED` so multiple relay replicas can scale horizontally without lock contention.

## Architecture & Key Features

- **Concurrent-Safe Polling:** Uses `FOR UPDATE SKIP LOCKED` and partial index `idx_outbox_unpublished` (`WHERE published_at IS NULL`).
- **Observability:** Extracts `correlationId` from the `OrderCreated` JSON payload and forwards it as an SNS `MessageAttribute`, with structured JSON logging (`log/slog`).
- **AWS & LocalStack Ready:** Uses AWS SDK for Go v2 (`AWS_ENDPOINT_URL` for LocalStack locally, IAM Role credentials in AWS).
- **Co-located Unit Tests:** `internal/relay/relay_test.go` verifies batch publishing, `correlationId` propagation, and partial-failure safety without requiring Postgres or AWS.

## Prerequisites & Configuration

- **Go:** `1.24+` (built/tested with Go `1.27`)
- **Environment Variables:**
  - `POSTGRES_DSN` (default: `postgres://postgres:postgres@localhost:5432/payment_saga?sslmode=disable`)
  - `SNS_TOPIC_ARN` (required in runtime, e.g., `arn:aws:sns:us-east-1:000000000000:order-events`)
  - `AWS_REGION` (default: `us-east-1`)
  - `AWS_ENDPOINT_URL` (optional; set to `http://localhost:4566` for LocalStack)
  - `POLL_INTERVAL_MS` (default: `500`)
  - `BATCH_SIZE` (default: `20`)

## Running & Testing

```powershell
# Run unit tests
cd src/OutboxRelay
go test ./...

# Run locally
go run ./cmd/relay
```
