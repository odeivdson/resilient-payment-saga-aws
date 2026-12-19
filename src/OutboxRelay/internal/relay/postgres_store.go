package relay

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}

// ClaimBatch atomically claims unpublished pending rows (or expired leases) using a short
// UPDATE ... RETURNING query so no DB transaction or lock is held during external SNS calls.
func (s *PostgresStore) ClaimBatch(ctx context.Context, limit int, leaseDuration time.Duration) ([]OutboxRecord, error) {
	const query = `
		WITH cte AS (
			SELECT id
			FROM outbox_messages
			WHERE published_at IS NULL
			  AND (
				status = 'PENDING'
				OR (status = 'PROCESSING' AND locked_until <= NOW())
			  )
			ORDER BY created_at ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox_messages o
		SET status       = 'PROCESSING',
		    attempts     = o.attempts + 1,
		    locked_until = NOW() + make_interval(secs => $2)
		FROM cte
		WHERE o.id = cte.id
		RETURNING o.id::text, o.aggregate_type, o.aggregate_id::text, o.event_type, o.payload, o.attempts, o.created_at
	`
	leaseSeconds := leaseDuration.Seconds()
	if leaseSeconds <= 0 {
		leaseSeconds = 30
	}

	rows, err := s.pool.Query(ctx, query, limit, leaseSeconds)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	records := make([]OutboxRecord, 0, limit)
	for rows.Next() {
		var rec OutboxRecord
		if err := rows.Scan(
			&rec.ID,
			&rec.AggregateType,
			&rec.AggregateID,
			&rec.EventType,
			&rec.Payload,
			&rec.Attempts,
			&rec.CreatedAt,
		); err != nil {
			return nil, err
		}
		records = append(records, rec)
	}
	return records, rows.Err()
}

func (s *PostgresStore) MarkPublished(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	// Cast the parameter array to uuid[] (not the column) so PostgreSQL uses the PK index.
	const query = `
		UPDATE outbox_messages
		SET published_at = NOW(),
		    status       = 'PUBLISHED',
		    locked_until = NULL,
		    last_error   = NULL
		WHERE id = ANY($1::uuid[])
	`
	_, err := s.pool.Exec(ctx, query, ids)
	return err
}

func (s *PostgresStore) MarkFailed(ctx context.Context, id string, lastError string, maxAttempts int) error {
	const query = `
		UPDATE outbox_messages
		SET status = CASE WHEN attempts >= $3 THEN 'QUARANTINED' ELSE 'PENDING' END,
		    locked_until = NULL,
		    last_error = left($2, 1024)
		WHERE id = $1::uuid
	`
	_, err := s.pool.Exec(ctx, query, id, lastError, maxAttempts)
	return err
}

func (s *PostgresStore) Quarantine(ctx context.Context, id string, reason string) error {
	const query = `
		UPDATE outbox_messages
		SET status       = 'QUARANTINED',
		    locked_until = NULL,
		    last_error   = left($2, 1024)
		WHERE id = $1::uuid
	`
	_, err := s.pool.Exec(ctx, query, id, reason)
	return err
}
