-- Initial PostgreSQL schema for resilient-payment-saga-aws
-- Mounted into docker-entrypoint-initdb.d to prevent startup races between .NET and Go services.
-- Keep synchronized with src/OrderApi/OrderApi.Infrastructure/Persistence/DatabaseInitializer.cs.

CREATE TABLE IF NOT EXISTS orders (
    id          UUID PRIMARY KEY,
    customer_id UUID NOT NULL,
    caller_id   VARCHAR(128) NOT NULL DEFAULT 'anonymous',
    amount      NUMERIC(18, 2) NOT NULL,
    currency    VARCHAR(3) NOT NULL,
    status      VARCHAR(32) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_orders_caller_id
    ON orders (caller_id);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    caller_id       VARCHAR(128) NOT NULL DEFAULT 'anonymous',
    key             VARCHAR(128) NOT NULL,
    request_hash    VARCHAR(64) NOT NULL,
    response_status INTEGER NOT NULL,
    response_body   JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL,
    expires_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (caller_id, key)
);

CREATE INDEX IF NOT EXISTS idx_idempotency_expires_at
    ON idempotency_keys (expires_at);

CREATE TABLE IF NOT EXISTS outbox_messages (
    id             UUID PRIMARY KEY,
    aggregate_type VARCHAR(64) NOT NULL,
    aggregate_id   UUID NOT NULL,
    event_type     VARCHAR(128) NOT NULL,
    payload        JSONB NOT NULL,
    status         VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    attempts       INTEGER NOT NULL DEFAULT 0,
    locked_until   TIMESTAMPTZ NULL,
    last_error     TEXT NULL,
    created_at     TIMESTAMPTZ NOT NULL,
    published_at   TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox_messages (created_at)
    WHERE published_at IS NULL AND status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_outbox_published_at
    ON outbox_messages (published_at)
    WHERE published_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS processed_messages (
    message_id   VARCHAR(128) PRIMARY KEY,
    order_id     UUID NOT NULL,
    status       VARCHAR(32) NOT NULL,
    locked_until TIMESTAMPTZ NULL,
    processed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_processed_order_id
    ON processed_messages (order_id);

-- Retention / FinOps maintenance examples (run via scheduled batch job):
-- DELETE FROM idempotency_keys WHERE expires_at < NOW() - INTERVAL '1 day';
-- DELETE FROM outbox_messages WHERE published_at < NOW() - INTERVAL '7 days';
