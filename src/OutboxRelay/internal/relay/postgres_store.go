package relay

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}

func (s *PostgresStore) BeginBatch(ctx context.Context) (OutboxBatchTx, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &postgresBatchTx{tx: tx}, nil
}

type postgresBatchTx struct {
	tx pgx.Tx
}

func (p *postgresBatchTx) FetchUnpublished(ctx context.Context, limit int) ([]OutboxRecord, error) {
	const query = `
		SELECT id::text, aggregate_type, aggregate_id::text, event_type, payload, created_at
		FROM outbox_messages
		WHERE published_at IS NULL
		ORDER BY created_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`
	rows, err := p.tx.Query(ctx, query, limit)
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
			&rec.CreatedAt,
		); err != nil {
			return nil, err
		}
		records = append(records, rec)
	}
	return records, rows.Err()
}

func (p *postgresBatchTx) MarkPublished(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	// Cast the parameter array to uuid[] (not the column) so PostgreSQL uses the PK index.
	const query = `
		UPDATE outbox_messages
		SET published_at = NOW()
		WHERE id = ANY($1::uuid[])
	`
	_, err := p.tx.Exec(ctx, query, ids)
	return err
}

func (p *postgresBatchTx) Commit(ctx context.Context) error {
	return p.tx.Commit(ctx)
}

func (p *postgresBatchTx) Rollback(ctx context.Context) error {
	return p.tx.Rollback(ctx)
}
