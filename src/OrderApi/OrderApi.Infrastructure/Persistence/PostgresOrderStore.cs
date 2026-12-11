using System.Text.Json;
using Npgsql;
using NpgsqlTypes;
using OrderApi.Application.Abstractions;
using OrderApi.Application.Orders;
using OrderApi.Domain.Entities;

namespace OrderApi.Infrastructure.Persistence;

/// <summary>
/// PostgreSQL-backed transactional store for Orders, Outbox Messages, and Idempotency Keys.
/// </summary>
public sealed class PostgresOrderStore : IOrderStore
{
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
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        const string insertIdempotencySql = """
            INSERT INTO idempotency_keys (key, request_hash, response_status, response_body, created_at, expires_at)
            VALUES (@key, @request_hash, @response_status, @response_body::jsonb, @created_at, @expires_at)
            ON CONFLICT (key) DO NOTHING
            RETURNING key;
            """;

        string? insertedKey;
        await using (var idempCmd = new NpgsqlCommand(insertIdempotencySql, connection, transaction))
        {
            idempCmd.Parameters.AddWithValue("key", idempotencyRecord.Key);
            idempCmd.Parameters.AddWithValue("request_hash", idempotencyRecord.RequestHash);
            idempCmd.Parameters.AddWithValue("response_status", idempotencyRecord.ResponseStatus);
            idempCmd.Parameters.AddWithValue("response_body", NpgsqlDbType.Jsonb, idempotencyRecord.ResponseBody);
            idempCmd.Parameters.AddWithValue("created_at", idempotencyRecord.CreatedAt);
            idempCmd.Parameters.AddWithValue("expires_at", idempotencyRecord.ExpiresAt);

            insertedKey = (string?)await idempCmd.ExecuteScalarAsync(cancellationToken);
        }

        if (insertedKey is null)
        {
            const string selectExistingSql = """
                SELECT request_hash, response_status, response_body::text
                FROM idempotency_keys
                WHERE key = @key;
                """;

            await using var selectCmd = new NpgsqlCommand(selectExistingSql, connection, transaction);
            selectCmd.Parameters.AddWithValue("key", idempotencyRecord.Key);

            await using var reader = await selectCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                throw new InvalidOperationException("Idempotency key conflict occurred but existing record could not be read.");
            }

            var existingHash = reader.GetString(0);
            var existingStatus = reader.GetInt32(1);
            var existingBody = reader.GetString(2);

            await reader.CloseAsync();
            await transaction.RollbackAsync(cancellationToken);

            if (!string.Equals(existingHash, idempotencyRecord.RequestHash, StringComparison.Ordinal))
            {
                var conflictBody = JsonSerializer.Serialize(new
                {
                    error = "idempotency_conflict",
                    message = "Idempotency-Key was already used with a different request payload."
                });
                return new StoreCreateResult(StoreCreateOutcome.Conflict, 422, conflictBody);
            }

            return new StoreCreateResult(StoreCreateOutcome.Replayed, existingStatus, existingBody);
        }

        const string insertOrderSql = """
            INSERT INTO orders (id, customer_id, amount, currency, status, created_at, updated_at)
            VALUES (@id, @customer_id, @amount, @currency, @status, @created_at, @updated_at);
            """;

        await using (var orderCmd = new NpgsqlCommand(insertOrderSql, connection, transaction))
        {
            orderCmd.Parameters.AddWithValue("id", order.Id);
            orderCmd.Parameters.AddWithValue("customer_id", order.CustomerId);
            orderCmd.Parameters.AddWithValue("amount", order.Amount);
            orderCmd.Parameters.AddWithValue("currency", order.Currency);
            orderCmd.Parameters.AddWithValue("status", order.Status.ToString().ToUpperInvariant());
            orderCmd.Parameters.AddWithValue("created_at", order.CreatedAt);
            orderCmd.Parameters.AddWithValue("updated_at", order.UpdatedAt);

            await orderCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        const string insertOutboxSql = """
            INSERT INTO outbox_messages (id, aggregate_type, aggregate_id, event_type, payload, created_at, published_at)
            VALUES (@id, @aggregate_type, @aggregate_id, @event_type, @payload::jsonb, @created_at, NULL);
            """;

        await using (var outboxCmd = new NpgsqlCommand(insertOutboxSql, connection, transaction))
        {
            outboxCmd.Parameters.AddWithValue("id", outboxMessage.Id);
            outboxCmd.Parameters.AddWithValue("aggregate_type", outboxMessage.AggregateType);
            outboxCmd.Parameters.AddWithValue("aggregate_id", outboxMessage.AggregateId);
            outboxCmd.Parameters.AddWithValue("event_type", outboxMessage.EventType);
            outboxCmd.Parameters.AddWithValue("payload", NpgsqlDbType.Jsonb, outboxMessage.Payload);
            outboxCmd.Parameters.AddWithValue("created_at", outboxMessage.CreatedAt);

            await outboxCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);

        return new StoreCreateResult(
            StoreCreateOutcome.Created,
            idempotencyRecord.ResponseStatus,
            idempotencyRecord.ResponseBody);
    }

    public async Task<OrderDto?> GetOrderByIdAsync(Guid orderId, CancellationToken cancellationToken = default)
    {
        const string sql = """
            SELECT id, customer_id, amount, currency, status, created_at, updated_at
            FROM orders
            WHERE id = @id;
            """;

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue("id", orderId);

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
