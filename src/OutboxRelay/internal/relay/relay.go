package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"regexp"
	"strings"
	"time"
)

const (
	DefaultMaxAttempts    = 5
	DefaultPublishTimeout = 5 * time.Second
	DefaultDBOpTimeout    = 5 * time.Second
	// Keep lease comfortably above worst-case single-record publish + DB mark time.
	DefaultLeaseDuration  = 2 * time.Minute
	MaxErrorBackoff       = 30 * time.Second
)

var relayUUIDRegex = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

var (
	ErrInvalidOutboxRecord = errors.New("invalid outbox record")
	ErrPublishFailed       = errors.New("failed to publish outbox event")
	ErrMarkPublishedFailed = errors.New("failed to mark outbox records published")
)

// OutboxRecord represents a claimed row from outbox_messages.
type OutboxRecord struct {
	ID            string
	AggregateType string
	AggregateID   string
	EventType     string
	Payload       []byte
	Attempts      int
	CreatedAt     time.Time
}

// OutboxStore decouples short claim/update DB operations from external SNS network calls.
type OutboxStore interface {
	ClaimBatch(ctx context.Context, limit int, leaseDuration time.Duration) ([]OutboxRecord, error)
	MarkPublished(ctx context.Context, ids []string) error
	MarkFailed(ctx context.Context, id string, lastError string, maxAttempts int) error
	Quarantine(ctx context.Context, id string, reason string) error
}

// EventPublisher publishes an outbox event to SNS/SQS.
type EventPublisher interface {
	Publish(ctx context.Context, record OutboxRecord, correlationID string) error
}

// Relay claims PostgreSQL outbox_messages in a short transaction, publishes outside DB locks,
// and records published/retry/quarantined state per message to prevent head-of-line blocking.
type Relay struct {
	store          OutboxStore
	publisher      EventPublisher
	logger         *slog.Logger
	batchSize      int
	maxAttempts    int
	publishTimeout time.Duration
	leaseDuration  time.Duration
}

func NewRelay(store OutboxStore, publisher EventPublisher, logger *slog.Logger, batchSize int) *Relay {
	if batchSize <= 0 {
		batchSize = 20
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Relay{
		store:          store,
		publisher:      publisher,
		logger:         logger,
		batchSize:      batchSize,
		maxAttempts:    DefaultMaxAttempts,
		publishTimeout: DefaultPublishTimeout,
		leaseDuration:  DefaultLeaseDuration,
	}
}

// RunLoop polls until ctx is cancelled, applying exponential backoff with jitter on errors.
func (r *Relay) RunLoop(ctx context.Context, pollInterval time.Duration) {
	consecutiveErrors := 0
	for {
		if ctx.Err() != nil {
			r.logger.Info("outbox relay shutting down")
			return
		}

		_, err := r.RunOnce(ctx)
		var wait time.Duration
		if err != nil && ctx.Err() == nil {
			consecutiveErrors++
			wait = computeBackoff(pollInterval, consecutiveErrors, MaxErrorBackoff)
			r.logger.Error("outbox relay cycle failed",
				"errorCode", classifyErrorCode(err),
				"consecutiveErrors", consecutiveErrors,
				"backoffMs", wait.Milliseconds(),
				"error", err,
			)
		} else {
			consecutiveErrors = 0
			wait = pollInterval
		}

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			r.logger.Info("outbox relay shutting down")
			return
		case <-timer.C:
		}
	}
}

// RunOnce claims up to batchSize unpublished outbox records, publishes each outside any DB tx,
// quarantines invalid records so they cannot block newer events, and persists outcomes.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	records, err := r.store.ClaimBatch(ctx, r.batchSize, r.leaseDuration)
	if err != nil {
		return 0, fmt.Errorf("claim batch: %w", err)
	}
	if len(records) == 0 {
		return 0, nil
	}

	publishedCount := 0
	var firstErr error

	for _, rec := range records {
		correlationID, valErr := validateAndExtractCorrelationID(rec)
		if valErr != nil {
			qCtx, qCancel := boundedContext(ctx, DefaultDBOpTimeout)
			qErr := r.store.Quarantine(qCtx, rec.ID, valErr.Error())
			qCancel()
			if qErr != nil {
				r.logger.Error("failed to quarantine invalid outbox record",
					"outboxId", rec.ID,
					"error", qErr,
				)
			} else {
				r.logger.Warn("invalid outbox record quarantined",
					"outboxId", rec.ID,
					"errorCode", "invalid_outbox_record",
					"reason", valErr.Error(),
				)
			}
			if firstErr == nil {
				firstErr = fmt.Errorf("%w: id=%s: %v", ErrInvalidOutboxRecord, rec.ID, valErr)
			}
			continue
		}

		pubCtx, cancel := context.WithTimeout(ctx, r.publishTimeout)
		pubErr := r.publisher.Publish(pubCtx, rec, correlationID)
		cancel()

		if pubErr != nil {
			if isPermanentPublishError(pubErr) {
				qCtx, qCancel := boundedContext(ctx, DefaultDBOpTimeout)
				qErr := r.store.Quarantine(qCtx, rec.ID, pubErr.Error())
				qCancel()
				if qErr != nil {
					r.logger.Error("failed to quarantine permanent publish error",
						"outboxId", rec.ID,
						"error", qErr,
					)
				} else {
					r.logger.Warn("outbox record quarantined due to permanent publish error",
						"outboxId", rec.ID,
						"errorCode", "sns_permanent_error",
						"error", pubErr,
					)
				}
			} else {
				mCtx, mCancel := boundedContext(ctx, DefaultDBOpTimeout)
				mErr := r.store.MarkFailed(mCtx, rec.ID, pubErr.Error(), r.maxAttempts)
				mCancel()
				if mErr != nil {
					r.logger.Error("failed to record outbox publish failure",
						"outboxId", rec.ID,
						"error", mErr,
					)
				}
			}
			if firstErr == nil {
				firstErr = fmt.Errorf("%w: outboxId=%s: %v", ErrPublishFailed, rec.ID, pubErr)
			}
			continue
		}

		// Mark published immediately per record to shrink the crash-duplicate window from batchSize to 1.
		mCtx, mCancel := boundedContext(ctx, DefaultDBOpTimeout)
		markErr := r.store.MarkPublished(mCtx, []string{rec.ID})
		mCancel()
		if markErr != nil {
			r.logger.Error("failed to mark published outbox record; duplicate delivery possible",
				"outboxId", rec.ID,
				"errorCode", "outbox_mark_published_failed",
				"error", markErr,
			)
			if firstErr == nil {
				firstErr = fmt.Errorf("%w: %v", ErrMarkPublishedFailed, markErr)
			}
			continue
		}

		publishedCount++
		r.logger.Info("outbox event published",
			"outboxId", rec.ID,
			"aggregateId", rec.AggregateID,
			"eventType", rec.EventType,
			"correlationId", correlationID,
		)
	}

	return publishedCount, firstErr
}

func boundedContext(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if parent.Err() != nil {
		return context.WithTimeout(context.Background(), timeout)
	}
	return context.WithTimeout(parent, timeout)
}

func isPermanentPublishError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "InvalidParameter") ||
		strings.Contains(msg, "NotFound") ||
		strings.Contains(msg, "AuthorizationError") ||
		strings.Contains(msg, "AccessDenied") ||
		strings.Contains(msg, "KMSDisabled")
}

func computeBackoff(base time.Duration, attempt int, maxWait time.Duration) time.Duration {
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	wait := base
	for i := 1; i < attempt && wait < maxWait; i++ {
		wait *= 2
	}
	if wait > maxWait {
		wait = maxWait
	}
	// Add up to 25% jitter to prevent thundering herd across replicas.
	jitterRange := wait / 4
	if jitterRange <= 0 {
		return wait
	}
	return wait + time.Duration(rand.Int64N(int64(jitterRange)))
}

func validateAndExtractCorrelationID(rec OutboxRecord) (string, error) {
	if rec.ID == "" || rec.EventType == "" || len(rec.Payload) == 0 {
		return "", errors.New("missing required outbox fields (id, eventType, or payload)")
	}
	var envelope struct {
		CorrelationID string `json:"correlationId"`
	}
	if err := json.Unmarshal(rec.Payload, &envelope); err != nil {
		return "", fmt.Errorf("malformed JSON payload: %w", err)
	}
	if envelope.CorrelationID != "" && !relayUUIDRegex.MatchString(envelope.CorrelationID) {
		return "", errors.New("invalid correlationId: must be a valid UUID")
	}
	return envelope.CorrelationID, nil
}

func classifyErrorCode(err error) string {
	switch {
	case errors.Is(err, ErrInvalidOutboxRecord):
		return "invalid_outbox_record"
	case errors.Is(err, ErrPublishFailed):
		return "sns_publish_failed"
	case errors.Is(err, ErrMarkPublishedFailed):
		return "outbox_mark_published_failed"
	default:
		return "outbox_relay_error"
	}
}
