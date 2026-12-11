# Integration & End-to-End Tests

This directory holds cross-service integration and failure/retry scenario tests (`OrderApi -> PostgreSQL Outbox -> SNS/SQS -> PaymentWorker -> DLQ`).

## Running E2E Verification Locally

1. Start the local stack:
   ```powershell
   docker compose up -d --build --wait
   ```
2. Run the E2E verification script (requires PowerShell + AWS CLI):
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\tests\e2e_smoke.ps1
   ```
3. Tear down:
   ```powershell
   docker compose down -v
   ```

Service-level unit tests are co-located with their respective services:
- `.NET OrderApi`: `src/OrderApi/OrderApi.UnitTests/`
- `Go OutboxRelay`: `src/OutboxRelay/internal/relay/relay_test.go`
- `Go PaymentWorker`: `src/PaymentWorker/internal/worker/worker_test.go`
