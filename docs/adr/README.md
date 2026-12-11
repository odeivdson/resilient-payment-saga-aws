# Architecture Decision Records

This directory captures the key architectural, distributed-systems, AWS SAA-C03, and FinOps decisions for `resilient-payment-saga-aws`.

| ADR | Title | Status | Focus |
| --- | --- | --- | --- |
| [ADR-0001](0001-transactional-outbox-postgresql-go-relay.md) | Transactional Outbox Pattern with PostgreSQL and Go Relay | Accepted | Distributed Systems, Data Consistency |
| [ADR-0002](0002-sqs-sns-vs-kafka-msk.md) | Amazon SNS + SQS vs. Amazon MSK (Kafka) for Saga Messaging | Accepted | AWS SAA-C03, Messaging, Decoupling |
| [ADR-0003](0003-idempotency-and-dlq-poison-pill-strategy.md) | End-to-End Idempotency and DLQ Poison-Pill Isolation | Accepted | Reliability, Retry Semantics |
| [ADR-0004](0004-aws-finops-cost-estimation.md) | AWS FinOps Cost Estimation & Right-Sizing | Accepted | FinOps, Architecture Trade-offs |
