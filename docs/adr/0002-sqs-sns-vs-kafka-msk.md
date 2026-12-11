# ADR-0002: Amazon SNS + SQS vs. Amazon MSK (Kafka) for Saga Messaging

- **Status:** Accepted
- **Date:** 2026-12-11
- **Authors:** Deivdson Oliveira

## Context

The payment saga requires reliable asynchronous communication between the Outbox Relay and one or more downstream consumers (Payment Processor Worker, and potentially future Notification or Audit consumers). On AWS, the two primary messaging architectures are:

1. **Amazon SNS + Amazon SQS** (Pub/Sub fan-out + managed queues with native Dead-Letter Queues).
2. **Amazon MSK (Managed Streaming for Apache Kafka)** (distributed commit log).

This decision directly aligns with **AWS Solutions Architect – Associate (SAA-C03)** decoupling and resiliency patterns.

## Decision

We will use **Amazon SNS (fan-out) + Amazon SQS (Standard Queue with DLQ redrive policy)** for the payment saga messaging backbone.

- **SNS Topic (`order-events`):** Decouples the Outbox Relay from downstream consumers and enables future fan-out (e.g., analytics, notifications) without modifying the publisher.
- **SQS Queue (`payment-processing-queue`):** Subscribed to the SNS topic with `RawMessageDelivery = true` (or structured envelope) and configured with a `VisibilityTimeout` greater than the worker's processing timeout.
- **SQS Dead-Letter Queue (`payment-processing-dlq`):** Attached via `RedrivePolicy` with `maxReceiveCount = 3` to isolate poison messages automatically.

```mermaid
flowchart LR
    Relay["Go Outbox Relay"] --> SNS["SNS Topic: order-events"]
    SNS --> SQS["SQS: payment-processing-queue"]
    SQS --> Worker["Go Payment Worker"]
    SQS -. "maxReceiveCount = 3" .-> DLQ["SQS DLQ: payment-processing-dlq"]
```

## Alternatives Considered

| Criteria | Amazon SNS + SQS | Amazon MSK (Kafka) |
| --- | --- | --- |
| **Operational Overhead** | Zero cluster management; serverless pay-per-request | Broker sizing, ZooKeeper/KRaft, partition rebalancing, storage scaling |
| **Baseline Cost (Low/Medium Volume)** | ~$0–$5/month (1M free SQS requests/mo) | ~$150–$300+/month minimum for 24/7 brokers |
| **DLQ & Poison-Pill Support** | Native `RedrivePolicy` + Console/CLI Redrive to Source | Must be built manually via custom dead-letter topics |
| **Event Replay / Log Retention** | No long-term log replay (max 14 days in SQS) | Native retention (days/weeks/compacted topics) |
| **Ordering** | Best-effort (Standard) or 300/3,000+ msg/s (FIFO) | Strict per-partition ordering at high throughput |

## Consequences

- **Positive:**
  - Near-zero idle cost and zero broker ops overhead.
  - Native DLQ redrive policy simplifies failure isolation and operational recovery.
  - Scales automatically with worker concurrency.
- **Negative:**
  - Standard SQS provides **at-least-once** and **best-effort ordering** (messages may arrive out of order or be duplicated).
  - No native event replay beyond queue retention; replay requires re-publishing from the PostgreSQL outbox/event log if needed.
- **Mitigations:**
  - Enforce consumer-side idempotency using `message_id` / `order_id` state checks ([ADR-0003](0003-idempotency-and-dlq-poison-pill-strategy.md)).
  - Use **SQS Standard** rather than **SQS FIFO** to avoid throughput bottlenecks and cross-message head-of-line blocking, relying on idempotent state transitions instead.
