# Integration & End-to-End Tests

This directory holds cross-service integration and failure/retry scenario tests (`OrderApi -> PostgreSQL Outbox -> SNS/SQS -> PaymentWorker -> DLQ`).

## Running E2E Verification Locally

### macOS / Linux (Bash)
```bash
docker compose up -d --build --wait
chmod +x ./tests/e2e_smoke.sh && ./tests/e2e_smoke.sh
docker compose down -v
```
*(Or simply `make up && make e2e && make down`.)*

### Windows (PowerShell)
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

### Troubleshooting: PowerShell Script Execution Permission (Windows)

If running `.\tests\e2e_smoke.ps1` directly fails with `running scripts is disabled on this system` (`PSSecurityException` / `UnauthorizedAccess`):

- **Option A (Recommended, one-time for your user, no Admin required):**
  ```powershell
  Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
  .\tests\e2e_smoke.ps1
  ```
- **Option B (One-off bypass without changing your system policy):**
  ```powershell
  powershell -ExecutionPolicy Bypass -File .\tests\e2e_smoke.ps1
  ```

Service-level unit tests are co-located with their respective services:
- `.NET OrderApi`: `src/OrderApi/OrderApi.UnitTests/`
- `Go OutboxRelay`: `src/OutboxRelay/internal/relay/relay_test.go`
- `Go PaymentWorker`: `src/PaymentWorker/internal/worker/worker_test.go`
