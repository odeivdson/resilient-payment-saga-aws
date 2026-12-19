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

// TryClaimMessage atomically inserts a PROCESSING marker with a 60s lease in processed_messages.
// Expired PROCESSING leases (e.g. after worker SIGKILL) are reclaimed safely.
func (s *PostgresPaymentStore) TryClaimMessage(
	ctx context.Context,
	messageID string,
	orderID string,
) (ClaimOutcome, error) {
	const sql = `
		WITH ins AS (
			INSERT INTO processed_messages (message_id, order_id, status, locked_until, processed_at)
			VALUES ($1, $2::uuid, 'PROCESSING', NOW() + INTERVAL '60 seconds', NOW())
			ON CONFLICT (message_id) DO UPDATE
				SET status       = 'PROCESSING',
				    locked_until = NOW() + INTERVAL '60 seconds',
				    processed_at = NOW()
				WHERE processed_messages.status = 'PROCESSING'
				  AND (processed_messages.locked_until IS NULL OR processed_messages.locked_until <= NOW())
			RETURNING status
		)
		SELECT
			EXISTS (SELECT 1 FROM ins) AS claimed,
			COALESCE((SELECT status FROM processed_messages WHERE message_id = $1), '') AS existing_status;
	`

	var claimed bool
	var existingStatus string
	if err := s.pool.QueryRow(ctx, sql, messageID, orderID).Scan(&claimed, &existingStatus); err != nil {
		return ClaimInProgress, err
	}
	if claimed {
		return ClaimAcquired, nil
	}
	if existingStatus == "PAID" {
		return ClaimAlreadyPaid, nil
	}
	if existingStatus == "FAILED" {
		return ClaimAlreadyFailed, nil
	}
	return ClaimInProgress, nil
}

// FinalizeOrder atomically transitions the claimed processed_messages row and the Order status.
func (s *PostgresPaymentStore) FinalizeOrder(
	ctx context.Context,
	messageID string,
	orderID string,
	status string,
) error {
	const sql = `
		WITH upd_processed AS (
			UPDATE processed_messages
			SET status = $3, locked_until = NULL, processed_at = NOW()
			WHERE message_id = $1
			  AND status IN ('PROCESSING', $3)
			RETURNING message_id
		)
		UPDATE orders
		SET status = $3, updated_at = NOW()
		WHERE id = $2::uuid
		  AND status = 'PENDING'
		  AND EXISTS (SELECT 1 FROM upd_processed);
	`
	_, err := s.pool.Exec(ctx, sql, messageID, orderID, status)
	return err
}

// ReleaseClaim removes an unfinished PROCESSING claim after a transient gateway failure so retries proceed.
func (s *PostgresPaymentStore) ReleaseClaim(ctx context.Context, messageID string) error {
	const sql = `DELETE FROM processed_messages WHERE message_id = $1 AND status = 'PROCESSING';`
	_, err := s.pool.Exec(ctx, sql, messageID)
	return err
}
