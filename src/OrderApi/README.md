# OrderApi (.NET 10 Minimal API)

The **Order & Payment Initiation API** for `resilient-payment-saga-aws`, implemented using **ASP.NET Core Minimal APIs** (defined in [`OrderApi.Api/Program.cs`](OrderApi.Api/Program.cs), without MVC Controllers). It serves as the synchronous entry point of the saga, responsible for accepting order requests, enforcing API-level idempotency, and atomically persisting both domain state and outbox events.

## Why It Exists

In distributed payment systems, writing to a database and publishing to a message broker in separate steps creates dual-write inconsistencies. `OrderApi` eliminates this by persisting the `Order` aggregate, the `IdempotencyRecord`, and the `OutboxMessage` inside a single PostgreSQL ACID transaction.

## Architecture & Design

- **Clean Architecture + DDD:**
  - `OrderApi.Domain`: `Order` aggregate root, `OutboxMessage`, `IdempotencyRecord`, `OrderStatus`, and `DomainException` invariants.
  - `OrderApi.Application`: `CreateOrderHandler` use case, canonical SHA-256 request hashing, idempotency replay/conflict logic, and `IOrderStore` port.
  - `OrderApi.Infrastructure`: `PostgresOrderStore` (explicit `Npgsql` transactions with `INSERT ... ON CONFLICT DO NOTHING RETURNING`) and idempotent `DatabaseInitializer`.
  - `OrderApi.Api`: **ASP.NET Core Minimal API** entrypoint (`Program.cs`) — intentionally uses Minimal APIs instead of MVC Controllers for low-overhead HTTP routing, `Idempotency-Key` header enforcement, `BadHttpRequestException` handling, and `X-Idempotency-Replayed` observability headers.
  - `OrderApi.UnitTests`: Co-located xUnit tests covering domain invariants, outbox creation, idempotent replay, and payload conflict detection.

## Endpoints

| Method | Path | Headers | Description |
| --- | --- | --- | --- |
| `POST` | `/api/v1/orders` | `Idempotency-Key` (required) | Creates an order (`202 Accepted`), replays cached response (`X-Idempotency-Replayed: true`), or rejects payload mismatch (`422 Unprocessable Entity`). |
| `GET` | `/api/v1/orders/{id}` | — | Returns the current order state (`PENDING`, `PAID`, `FAILED`). |
| `GET` | `/health` | — | Liveness/health probe. |
| `GET` | `/swagger` | — | Interactive OpenAPI / Swagger UI (enabled in `Development` or when `ENABLE_SWAGGER=true`). |

## Prerequisites & Configuration

- **.NET SDK:** `10.0` or later
- **PostgreSQL:** `16+` (for running the API; unit tests use an in-memory store and require no database)
- **Environment Variables:**
  - `POSTGRES_CONNECTION_STRING` (optional; defaults to `Host=localhost;Port=5432;Database=payment_saga;Username=postgres;Password=postgres`)

## Running & Testing

```powershell
# Run unit tests (no database required)
dotnet test src/OrderApi/OrderApi.slnx

# Run the API locally (requires PostgreSQL)
dotnet run --project src/OrderApi/OrderApi.Api/OrderApi.Api.csproj
```
