using Microsoft.Extensions.Logging;
using Npgsql;

namespace OrderApi.Infrastructure.Persistence;

/// <summary>
/// Idempotently provisions PostgreSQL tables and indexes required by the Order API,
/// Outbox Relay, and Payment Worker.
/// </summary>
public sealed class DatabaseInitializer
{
    private const string SchemaSql = """
        CREATE TABLE IF NOT EXISTS orders (
            id          UUID PRIMARY KEY,
            customer_id UUID NOT NULL,
            amount      NUMERIC(18, 2) NOT NULL,
            currency    VARCHAR(3) NOT NULL,
            status      VARCHAR(32) NOT NULL,
            created_at  TIMESTAMPTZ NOT NULL,
            updated_at  TIMESTAMPTZ NOT NULL
        );

        CREATE TABLE IF NOT EXISTS idempotency_keys (
            key             VARCHAR(128) PRIMARY KEY,
            request_hash    VARCHAR(64) NOT NULL,
            response_status INTEGER NOT NULL,
            response_body   JSONB NOT NULL,
            created_at      TIMESTAMPTZ NOT NULL,
            expires_at      TIMESTAMPTZ NOT NULL
        );

        CREATE TABLE IF NOT EXISTS outbox_messages (
            id             UUID PRIMARY KEY,
            aggregate_type VARCHAR(64) NOT NULL,
            aggregate_id   UUID NOT NULL,
            event_type     VARCHAR(128) NOT NULL,
            payload        JSONB NOT NULL,
            created_at     TIMESTAMPTZ NOT NULL,
            published_at   TIMESTAMPTZ NULL
        );

        CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
            ON outbox_messages (created_at)
            WHERE published_at IS NULL;

        CREATE TABLE IF NOT EXISTS processed_messages (
            message_id   VARCHAR(128) PRIMARY KEY,
            order_id     UUID NOT NULL,
            status       VARCHAR(32) NOT NULL,
            processed_at TIMESTAMPTZ NOT NULL
        );
        """;

    private readonly NpgsqlDataSource _dataSource;
    private readonly ILogger<DatabaseInitializer> _logger;

    public DatabaseInitializer(NpgsqlDataSource dataSource, ILogger<DatabaseInitializer> logger)
    {
        _dataSource = dataSource;
        _logger = logger;
    }

    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        await using var cmd = _dataSource.CreateCommand(SchemaSql);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
        _logger.LogInformation("PostgreSQL schema verified/initialized.");
    }
}
