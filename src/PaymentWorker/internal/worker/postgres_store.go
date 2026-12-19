package worker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresPaymentStore struct {
	pool *pgxpool.Pool
}

func NewPostgresPaymentStore(pool *pgxpool.Pool) *PostgresPaymentStore {
	return &PostgresPaymentStore{pool: pool}
}

func (s *PostgresPaymentStore) IsMessageProcessed(ctx context.Context, messageID string) (bool, error) {
	const sql = `SELECT EXISTS (SELECT 1 FROM processed_messages WHERE message_id = $1);`
	var exists bool
	if err := s.pool.QueryRow(ctx, sql, messageID).Scan(&exists); err != nil {
		return false, err
	}
	return exists, nil
}

func (s *PostgresPaymentStore) CompleteOrderIdempotently(
	ctx context.Context,
	messageID string,
	orderID string,
	status string,
) (bool, error) {
	const sql = `
		WITH ins_processed AS (
			INSERT INTO processed_messages (message_id, order_id, status, processed_at)
			VALUES ($1, $2::uuid, $3, NOW())
			ON CONFLICT (message_id) DO NOTHING
			RETURNING message_id
		),
		upd_order AS (
			UPDATE orders
			SET status = $3, updated_at = NOW()
			WHERE id = $2::uuid
			  AND status = 'PENDING'
			  AND EXISTS (SELECT 1 FROM ins_processed)
		)
		SELECT NOT EXISTS (SELECT 1 FROM ins_processed) AS already_processed;
	`

	var alreadyProcessed bool
	if err := s.pool.QueryRow(ctx, sql, messageID, orderID, status).Scan(&alreadyProcessed); err != nil {
		return false, err
	}
	return alreadyProcessed, nil
}
