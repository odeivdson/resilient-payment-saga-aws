package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"
)

// OutboxRecord represents an unpublished row from outbox_messages.
type OutboxRecord struct {
	ID            string
	AggregateType string
	AggregateID   string
	EventType     string
	Payload       []byte
	CreatedAt     time.Time
}

// OutboxBatchTx encapsulates fetching and marking a batch of outbox messages atomically.
type OutboxBatchTx interface {
	FetchUnpublished(ctx context.Context, limit int) ([]OutboxRecord, error)
	MarkPublished(ctx context.Context, ids []string) error
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// OutboxStore opens transactions for polling unpublished outbox rows.
type OutboxStore interface {
	BeginBatch(ctx context.Context) (OutboxBatchTx, error)
}

// EventPublisher publishes an outbox event to SNS/SQS.
type EventPublisher interface {
	Publish(ctx context.Context, record OutboxRecord, correlationID string) error
}

// Relay polls PostgreSQL outbox_messages and forwards them to EventPublisher.
type Relay struct {
	store     OutboxStore
	publisher EventPublisher
	logger    *slog.Logger
	batchSize int
}

func NewRelay(store OutboxStore, publisher EventPublisher, logger *slog.Logger, batchSize int) *Relay {
	if batchSize <= 0 {
		batchSize = 20
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Relay{
		store:     store,
		publisher: publisher,
		logger:    logger,
		batchSize: batchSize,
	}
}

// RunLoop polls until ctx is cancelled.
func (r *Relay) RunLoop(ctx context.Context, pollInterval time.Duration) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		if _, err := r.RunOnce(ctx); err != nil && ctx.Err() == nil {
			r.logger.Error("outbox relay cycle failed", "error", err)
		}

		select {
		case <-ctx.Done():
			r.logger.Info("outbox relay shutting down")
			return
		case <-ticker.C:
		}
	}
}

// RunOnce processes up to batchSize unpublished outbox records in a single transaction.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	tx, err := r.store.BeginBatch(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin batch: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	records, err := tx.FetchUnpublished(ctx, r.batchSize)
	if err != nil {
		return 0, fmt.Errorf("fetch unpublished: %w", err)
	}
	if len(records) == 0 {
		return 0, nil
	}

	publishedIDs := make([]string, 0, len(records))
	for _, rec := range records {
		correlationID := extractCorrelationID(rec.Payload)
		if err := r.publisher.Publish(ctx, rec, correlationID); err != nil {
			// Persist any messages already published in this batch before failing,
			// minimizing duplicate deliveries while preserving at-least-once semantics.
			if len(publishedIDs) > 0 {
				if markErr := tx.MarkPublished(ctx, publishedIDs); markErr == nil {
					_ = tx.Commit(ctx)
				}
			}
			return len(publishedIDs), fmt.Errorf("publish outbox id=%s: %w", rec.ID, err)
		}

		publishedIDs = append(publishedIDs, rec.ID)
		r.logger.Info("outbox event published",
			"outboxId", rec.ID,
			"aggregateId", rec.AggregateID,
			"eventType", rec.EventType,
			"correlationId", correlationID,
		)
	}

	if err := tx.MarkPublished(ctx, publishedIDs); err != nil {
		return 0, fmt.Errorf("mark published: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit batch: %w", err)
	}

	return len(publishedIDs), nil
}

func extractCorrelationID(payload []byte) string {
	var envelope struct {
		CorrelationID string `json:"correlationId"`
	}
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return ""
	}
	return envelope.CorrelationID
}
