# ADR-0003: End-to-End Idempotency and DLQ Poison-Pill Isolation

- **Status:** Accepted
- **Date:** 2026-12-11
- **Authors:** Deivdson Oliveira

## Context

In distributed payment systems, retries happen at every layer:
1. **Client -> Order API:** Network timeouts or mobile/browser retries can send the same `POST /api/v1/orders` request multiple times.
2. **Outbox Relay -> SNS/SQS:** Relay crash before `published_at` update can re-publish the same outbox event.
3. **SQS -> Payment Worker:** SQS Standard guarantees at-least-once delivery; visibility timeout expiration or worker restarts can deliver the same message more than once.
4. **Poison Pills:** Malformed payloads or permanent domain errors (e.g., invalid currency or permanently declined card) will fail on every retry. Without isolation, they block worker capacity and create noisy retry loops.

## Decision

We will enforce **defense-in-depth idempotency** at both the API boundary and the Worker boundary, combined with **bounded retries and SQS DLQ isolation**:

### 1. API Boundary Idempotency (.NET Order API)
- Clients must supply an `Idempotency-Key` header (UUID or opaque client token).
- Inside the same PostgreSQL transaction as order creation, the API inserts `(idempotency_key, request_hash, response_status, response_body)` into `idempotency_keys` with a `UNIQUE` constraint on `idempotency_key`.
- **Same key + same payload hash:** Return the stored response (`200`/`202`) without creating a duplicate order or outbox event.
- **Same key + different payload hash:** Reject with `422 Unprocessable Entity` (or `409 Conflict`) to prevent accidental key reuse across distinct requests.

### 2. Consumer Boundary Idempotency (Go Payment Worker)
- Each payment processing attempt checks/records `processed_messages (message_id PRIMARY KEY, order_id, status, processed_at)` or performs an atomic conditional state transition (`UPDATE orders SET status = 'PAID' WHERE id = $1 AND status = 'PENDING'`).
- Duplicate deliveries are acknowledged (deleted from SQS) without re-charging.

### 3. Retry & DLQ Poison-Pill Strategy
- **Transient failures** (e.g., simulated payment gateway `503` / timeout): The worker does **not** delete the SQS message. After `VisibilityTimeout` expires, SQS redelivers it.
- **Poison pills / max retries exceeded:** After `maxReceiveCount = 3`, SQS automatically moves the message to `payment-processing-dlq`.
- **Observability:** CloudWatch Alarm (in Terraform) monitors `ApproximateNumberOfMessagesVisible > 0` on the DLQ so operators are alerted immediately.

## Alternatives Considered

- **Distributed lock in Redis only:** Rejected because Redis state is separate from PostgreSQL, reintroducing dual-write inconsistency if the DB commit fails after acquiring/writing the idempotency key.
- **Infinite SQS retries without DLQ:** Rejected because poison-pill messages would continuously consume worker capacity and inflate compute/SQS costs.

## Consequences

- **Positive:** Eliminates duplicate order creation and duplicate payment charges under network retries and at-least-once delivery; prevents poison pills from starving healthy messages.
- **Negative:** Requires maintaining `idempotency_keys` and `processed_messages` tables and managing key TTL/cleanup.
- **Mitigations:** Include `expires_at` on `idempotency_keys` (e.g., 24h–7d retention) so old keys can be pruned safely in batches.
