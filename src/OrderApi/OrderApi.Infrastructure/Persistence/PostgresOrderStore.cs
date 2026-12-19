using Npgsql;
using NpgsqlTypes;
using OrderApi.Application.Abstractions;
using OrderApi.Application.Orders;
using OrderApi.Domain.Entities;

namespace OrderApi.Infrastructure.Persistence;

/// <summary>
/// PostgreSQL-backed transactional store for Orders, Outbox Messages, and Idempotency Keys.
/// Uses a single-round-trip writeable CTE to atomically enforce idempotency and write order + outbox.
/// </summary>
public sealed class PostgresOrderStore : IOrderStore
{
    private const string ConflictMessage =
        "Idempotency-Key was already used with a different request payload.";

    private const string CreateOrderCteSql = """
        WITH ins_idemp AS (
            INSERT INTO idempotency_keys (caller_id, key, request_hash, response_status, response_body, created_at, expires_at)
            VALUES (@caller_id, @key, @request_hash, @response_status, @response_body::jsonb, @created_at, @expires_at)
            ON CONFLICT (caller_id, key) DO UPDATE
                SET request_hash    = EXCLUDED.request_hash,
                    response_status = EXCLUDED.response_status,
                    response_body   = EXCLUDED.response_body,
                    created_at      = EXCLUDED.created_at,
                    expires_at      = EXCLUDED.expires_at
                WHERE idempotency_keys.expires_at <= @created_at
            RETURNING caller_id, key
        ),
        ins_order AS (
            INSERT INTO orders (id, customer_id, caller_id, amount, currency, status, created_at, updated_at)
            SELECT @order_id, @customer_id, @caller_id, @amount, @currency, @status, @created_at, @updated_at
            WHERE EXISTS (SELECT 1 FROM ins_idemp)
        ),
        ins_outbox AS (
            INSERT INTO outbox_messages (id, aggregate_type, aggregate_id, event_type, payload, status, attempts, created_at, published_at)
            SELECT @outbox_id, @aggregate_type, @order_id, @event_type, @payload::jsonb, 'PENDING', 0, @created_at, NULL
            WHERE EXISTS (SELECT 1 FROM ins_idemp)
        )
        SELECT
            EXISTS (SELECT 1 FROM ins_idemp) AS inserted,
            existing.request_hash,
            existing.response_status,
            existing.response_body::text
        FROM (SELECT 1) AS dummy
        LEFT JOIN idempotency_keys existing
            ON existing.caller_id = @caller_id
            AND existing.key = @key
            AND NOT EXISTS (SELECT 1 FROM ins_idemp);
        """;

    private readonly NpgsqlDataSource _dataSource;

    public PostgresOrderStore(NpgsqlDataSource dataSource)
    {
        _dataSource = dataSource;
    }

    public async Task<StoreCreateResult> CreateOrderWithOutboxAsync(
        Order order,
        OutboxMessage outboxMessage,
        IdempotencyRecord idempotencyRecord,
        CancellationToken cancellationToken = default)
    {
        await using var cmd = _dataSource.CreateCommand(CreateOrderCteSql);
        cmd.Parameters.AddWithValue("caller_id", idempotencyRecord.CallerId);
        cmd.Parameters.AddWithValue("key", idempotencyRecord.Key);
        cmd.Parameters.AddWithValue("request_hash", idempotencyRecord.RequestHash);
        cmd.Parameters.AddWithValue("response_status", idempotencyRecord.ResponseStatus);
        cmd.Parameters.AddWithValue("response_body", NpgsqlDbType.Jsonb, idempotencyRecord.ResponseBody);
        cmd.Parameters.AddWithValue("created_at", idempotencyRecord.CreatedAt);
        cmd.Parameters.AddWithValue("expires_at", idempotencyRecord.ExpiresAt);

        cmd.Parameters.AddWithValue("order_id", order.Id);
        cmd.Parameters.AddWithValue("customer_id", order.CustomerId);
        cmd.Parameters.AddWithValue("amount", order.Amount);
        cmd.Parameters.AddWithValue("currency", order.Currency);
        cmd.Parameters.AddWithValue("status", order.Status.ToString().ToUpperInvariant());
        cmd.Parameters.AddWithValue("updated_at", order.UpdatedAt);

        cmd.Parameters.AddWithValue("outbox_id", outboxMessage.Id);
        cmd.Parameters.AddWithValue("aggregate_type", outboxMessage.AggregateType);
        cmd.Parameters.AddWithValue("event_type", outboxMessage.EventType);
        cmd.Parameters.AddWithValue("payload", NpgsqlDbType.Jsonb, outboxMessage.Payload);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("Unexpected empty result from atomic order CTE.");
        }

        var inserted = reader.GetBoolean(0);
        if (inserted)
        {
            return new StoreCreateResult(
                StoreCreateOutcome.Created,
                idempotencyRecord.ResponseStatus,
                idempotencyRecord.ResponseBody);
        }

        if (reader.IsDBNull(1))
        {
            throw new InvalidOperationException("Idempotency key conflict occurred but existing record could not be read.");
        }

        var existingHash = reader.GetString(1);
        var existingStatus = reader.GetInt32(2);
        var existingBody = reader.GetString(3);

        if (!string.Equals(existingHash, idempotencyRecord.RequestHash, StringComparison.Ordinal))
        {
            return new StoreCreateResult(StoreCreateOutcome.Conflict, 422, ConflictMessage);
        }

        return new StoreCreateResult(StoreCreateOutcome.Replayed, existingStatus, existingBody);
    }

    public async Task<OrderDto?> GetOrderByIdAsync(
        Guid orderId,
        string callerId = "anonymous",
        CancellationToken cancellationToken = default)
    {
        const string sql = """
            SELECT id, customer_id, amount, currency, status, created_at, updated_at
            FROM orders
            WHERE id = @id
              AND caller_id = @caller_id;
            """;

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue("id", orderId);
        cmd.Parameters.AddWithValue("caller_id", string.IsNullOrWhiteSpace(callerId) ? "anonymous" : callerId.Trim());

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new OrderDto(
            OrderId: reader.GetGuid(0),
            CustomerId: reader.GetGuid(1),
            Amount: reader.GetDecimal(2),
            Currency: reader.GetString(3),
            Status: reader.GetString(4),
            CreatedAt: reader.GetFieldValue<DateTimeOffset>(5),
            UpdatedAt: reader.GetFieldValue<DateTimeOffset>(6));
    }
}
