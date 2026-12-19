-- Incremental migration for existing PostgreSQL volumes created before Phases 1-6.
-- Safe to run multiple times (idempotent DDL).

ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS caller_id VARCHAR(128) NOT NULL DEFAULT 'anonymous';

CREATE INDEX IF NOT EXISTS idx_orders_caller_id
    ON orders (caller_id);

ALTER TABLE idempotency_keys
    ADD COLUMN IF NOT EXISTS caller_id VARCHAR(128) NOT NULL DEFAULT 'anonymous';

CREATE INDEX IF NOT EXISTS idx_idempotency_expires_at
    ON idempotency_keys (expires_at);

ALTER TABLE outbox_messages
    ADD COLUMN IF NOT EXISTS status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    ADD COLUMN IF NOT EXISTS attempts INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ NULL,
    ADD COLUMN IF NOT EXISTS last_error TEXT NULL;

DROP INDEX IF EXISTS idx_outbox_unpublished;
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox_messages (created_at)
    WHERE published_at IS NULL AND status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_outbox_published_at
    ON outbox_messages (published_at)
    WHERE published_at IS NOT NULL;

ALTER TABLE processed_messages
    ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ NULL;

CREATE INDEX IF NOT EXISTS idx_processed_order_id
    ON processed_messages (order_id);

-- Promote idempotency_keys primary key to composite (caller_id, key) when migrating from legacy schema.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_class t ON c.conrelid = t.oid
        WHERE t.relname = 'idempotency_keys'
          AND c.contype = 'p'
          AND array_length(c.conkey, 1) = 1
    ) THEN
        ALTER TABLE idempotency_keys DROP CONSTRAINT idempotency_keys_pkey;
        ALTER TABLE idempotency_keys ADD CONSTRAINT idempotency_keys_pkey PRIMARY KEY (caller_id, key);
    END IF;
END $$;
