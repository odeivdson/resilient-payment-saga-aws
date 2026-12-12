# ADR-0001: Transactional Outbox Pattern with PostgreSQL and Go Relay

- **Status:** Accepted
- **Date:** 2026-12-11
- **Authors:** Deivdson Oliveira

## Context

In an order and payment workflow, the Order API must persist the order state and emit a domain event (`OrderCreated`) so downstream payment processing can execute asynchronously. Performing a **dual write** (writing to the database and publishing to Amazon SNS/SQS in the same request without distributed transactions) introduces two classic failure modes:

1. **Database commit succeeds, broker publish fails:** The order exists in the database, but no payment event is ever emitted (silent lost event).
2. **Broker publish succeeds, database commit fails or rolls back:** Downstream consumers process a payment for an order that does not exist (phantom event).

Two-phase commit (2PC / XA) across PostgreSQL and AWS managed messaging (SNS/SQS) is not supported and degrades availability.

## Decision

We will implement the **Transactional Outbox Pattern** using **PostgreSQL** (Amazon RDS in AWS) and a dedicated **Go Outbox Relay** service:

1. **Atomic Persistence (.NET Order API):** Within a single ACID database transaction, the Order API inserts:
   - The `orders` aggregate row.
   - The `idempotency_keys` record (if not already present).
   - The `outbox_messages` row containing the serialized event payload, `event_type`, `aggregate_id`, and `created_at`.
2. **Outbox Relay (Go):** A lightweight Go worker polls unpublished rows using `SELECT ... FOR UPDATE SKIP LOCKED`, publishes them to the Amazon SNS topic (or SQS queue in simplified local flows), and updates `published_at` in batches.
3. **At-Least-Once Delivery:** If the relay crashes after publishing to SNS/SQS but before updating `published_at`, it will re-publish on the next poll. Downstream consumers must therefore be idempotent (see [ADR-0003](0003-idempotency-and-dlq-poison-pill-strategy.md)).

```mermaid
sequenceDiagram
    participant Client
    participant OrderAPI as .NET Order API
    participant PG as PostgreSQL (RDS)
    participant Relay as Go Outbox Relay
    participant SNS as Amazon SNS / SQS

    Client->>OrderAPI: POST /api/v1/orders (Idempotency-Key)
    OrderAPI->>PG: BEGIN TX
    OrderAPI->>PG: INSERT orders + idempotency_keys + outbox_messages
    OrderAPI->>PG: COMMIT TX
    OrderAPI-->>Client: 202 Accepted

    loop Poll unpublished outbox rows
        Relay->>PG: SELECT ... WHERE published_at IS NULL FOR UPDATE SKIP LOCKED
        Relay->>SNS: Publish OrderCreated event
        Relay->>PG: UPDATE outbox_messages SET published_at = NOW()
    end
```

## Alternatives Considered

| Option | Pros | Cons | Verdict |
| --- | --- | --- | --- |
| **Dual-write in API** | Simplest initial code | Data loss / phantom events under partial failure | Rejected |
| **DynamoDB + DynamoDB Streams + Lambda** | Fully serverless, native CDC stream | Harder to model relational constraints & cross-table ACID transactions without complex single-table design; less portable for local Docker/PostgreSQL testing | Rejected for primary store |
| **PostgreSQL + Debezium (CDC)** | Zero polling overhead, sub-second latency | Requires Kafka Connect + Debezium operational footprint; overkill for this workload | Deferred (can replace Go Relay later without changing API) |
| **PostgreSQL + Go Outbox Relay** | Strong ACID guarantees, simple local Docker setup, low memory footprint (~15–25 MB RAM for Go relay) | Minor polling latency (e.g., 100–500 ms) and DB read load | **Accepted** |

## Consequences

- **Positive:** Guarantees **at-least-once** event publishing without 2PC; clean separation between .NET domain/API responsibilities and Go high-throughput relay/worker responsibilities, keeping FinOps compute cost low (~20 MB RAM for the Go relay vs. operating Kafka Connect/Debezium).
- **Negative:** Introduces polling load on PostgreSQL and small propagation latency (tunable via poll interval and batch size).
- **Mitigations:**
  - Partial index on `outbox_messages (created_at) WHERE published_at IS NULL` keeps poll queries fast.
  - `FOR UPDATE SKIP LOCKED` allows horizontal scaling of multiple Go Relay instances without duplicate lock contention.
  - Periodic archival/cleanup job removes old published rows to prevent table bloat.
