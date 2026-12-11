# Integration & End-to-End Tests

This directory is reserved for cross-service integration and failure/retry scenario tests (Order API -> PostgreSQL Outbox -> SNS/SQS -> Payment Worker -> DLQ).

Service-level unit tests are co-located with their respective services:
- `.NET OrderApi`: `src/OrderApi/OrderApi.UnitTests/`
- `Go OutboxRelay`: `src/OutboxRelay/*_test.go`
- `Go PaymentWorker`: `src/PaymentWorker/*_test.go`
