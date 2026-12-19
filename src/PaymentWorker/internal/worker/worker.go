package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	ErrPoisonPill       = errors.New("permanent payment rejection (poison pill)")
	ErrTransientGateway = errors.New("transient payment gateway timeout")

	uuidRegex     = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	currencyRegex = regexp.MustCompile(`^[A-Z]{3}$`)
)

const (
	MaxReceiveBackoff  = 30 * time.Second
	BaseReceiveBackoff = 500 * time.Millisecond
)

type QueueMessage struct {
	MessageID     string
	ReceiptHandle string
	Body          string
}

type OrderCreatedEvent struct {
	EventID       string      `json:"eventId"`
	EventType     string      `json:"eventType"`
	CorrelationID string      `json:"correlationId"`
	OrderID       string      `json:"orderId"`
	CustomerID    string      `json:"customerId"`
	Amount        json.Number `json:"amount"`
	AmountCents   int64       `json:"-"`
	Currency      string      `json:"currency"`
}

type QueueClient interface {
	ReceiveMessages(ctx context.Context) ([]QueueMessage, error)
	DeleteMessage(ctx context.Context, receiptHandle string) error
	ChangeMessageVisibility(ctx context.Context, receiptHandle string, timeoutSeconds int32) error
}

type ClaimOutcome int

const (
	ClaimAcquired ClaimOutcome = iota
	ClaimAlreadyPaid
	ClaimAlreadyFailed
	ClaimInProgress
)

type PaymentStore interface {
	TryClaimMessage(ctx context.Context, messageID string, orderID string) (ClaimOutcome, error)
	FinalizeOrder(ctx context.Context, messageID string, orderID string, status string) error
	ReleaseClaim(ctx context.Context, messageID string) error
}

type PaymentGateway interface {
	Charge(ctx context.Context, event OrderCreatedEvent) error
}

// SimulatedGateway provides deterministic local/demo behavior for happy paths,
// transient failures (503.00 / 50300 cents), and poison pills (666.66 / 66666 cents).
type SimulatedGateway struct {
	mu          sync.Mutex
	attempts    map[string]int
	maxTracked  int
}

func NewSimulatedGateway() *SimulatedGateway {
	return &SimulatedGateway{
		attempts:   make(map[string]int),
		maxTracked: 10000,
	}
}

func (g *SimulatedGateway) Charge(_ context.Context, event OrderCreatedEvent) error {
	if event.AmountCents == 66666 {
		return ErrPoisonPill
	}
	if event.AmountCents == 50300 {
		g.mu.Lock()
		defer g.mu.Unlock()
		if len(g.attempts) >= g.maxTracked {
			clear(g.attempts)
		}
		g.attempts[event.OrderID]++
		if g.attempts[event.OrderID] == 1 {
			return ErrTransientGateway
		}
		delete(g.attempts, event.OrderID)
	}
	return nil
}

type Worker struct {
	queue       QueueClient
	store       PaymentStore
	gateway     PaymentGateway
	logger      *slog.Logger
	concurrency int
}

func NewWorker(queue QueueClient, store PaymentStore, gateway PaymentGateway, logger *slog.Logger) *Worker {
	return NewWorkerWithConcurrency(queue, store, gateway, logger, 4)
}

func NewWorkerWithConcurrency(queue QueueClient, store PaymentStore, gateway PaymentGateway, logger *slog.Logger, concurrency int) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	if concurrency <= 0 {
		concurrency = 1
	}
	return &Worker{
		queue:       queue,
		store:       store,
		gateway:     gateway,
		logger:      logger,
		concurrency: concurrency,
	}
}

func (w *Worker) RunLoop(ctx context.Context) {
	consecutiveErrors := 0
	for {
		if ctx.Err() != nil {
			w.logger.Info("payment worker shutting down")
			return
		}

		messages, err := w.queue.ReceiveMessages(ctx)
		if err != nil {
			if ctx.Err() != nil {
				continue
			}
			consecutiveErrors++
			wait := computeBackoff(BaseReceiveBackoff, consecutiveErrors, MaxReceiveBackoff)
			w.logger.Error("failed to receive SQS messages",
				"consecutiveErrors", consecutiveErrors,
				"backoffMs", wait.Milliseconds(),
				"error", err,
			)
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			continue
		}
		consecutiveErrors = 0

		w.processBatch(ctx, messages)
	}
}

func (w *Worker) processBatch(ctx context.Context, messages []QueueMessage) {
	if len(messages) == 0 {
		return
	}
	if w.concurrency <= 1 || len(messages) == 1 {
		for _, msg := range messages {
			w.handleMessage(ctx, msg)
		}
		return
	}

	sem := make(chan struct{}, w.concurrency)
	var wg sync.WaitGroup
	for _, msg := range messages {
		sem <- struct{}{}
		wg.Add(1)
		go func(m QueueMessage) {
			defer wg.Done()
			defer func() { <-sem }()
			w.handleMessage(ctx, m)
		}(msg)
	}
	wg.Wait()
}

func (w *Worker) handleMessage(ctx context.Context, msg QueueMessage) {
	if err := w.ProcessMessage(ctx, msg); err != nil {
		w.logger.Warn("message processing failed; leaving in queue for retry/DLQ",
			"messageId", msg.MessageID,
			"error", err,
		)
	}
}

func (w *Worker) ProcessMessage(ctx context.Context, msg QueueMessage) error {
	event, err := decodeOrderCreated(msg.Body)
	if err != nil {
		// Malformed payload is a poison pill: do NOT delete so SQS routes it to DLQ.
		return fmt.Errorf("decode payload: %w", err)
	}

	// Atomically claim the message BEFORE calling the external payment gateway to prevent
	// both sequential AND concurrent double-charges across goroutines/replicas.
	claim, err := w.store.TryClaimMessage(ctx, event.EventID, event.OrderID)
	if err != nil {
		return fmt.Errorf("claim idempotency eventId=%s: %w", event.EventID, err)
	}
	switch claim {
	case ClaimAlreadyPaid:
		if err := w.queue.DeleteMessage(ctx, msg.ReceiptHandle); err != nil {
			return fmt.Errorf("delete duplicate sqs message=%s: %w", msg.MessageID, err)
		}
		w.logger.Info("duplicate message skipped idempotently before charge",
			"messageId", msg.MessageID,
			"eventId", event.EventID,
			"orderId", event.OrderID,
			"correlationId", event.CorrelationID,
		)
		return nil
	case ClaimAlreadyFailed:
		// Keep previously rejected poison-pill messages in SQS so redrive routes them to the DLQ.
		return fmt.Errorf("order=%s already marked FAILED (poison pill): %w", event.OrderID, ErrPoisonPill)
	case ClaimInProgress:
		return fmt.Errorf("message eventId=%s already being processed concurrently", event.EventID)
	}

	if err := w.gateway.Charge(ctx, event); err != nil {
		if errors.Is(err, ErrPoisonPill) {
			// Record FAILED order state idempotently while keeping the SQS message so it routes to DLQ.
			if dbErr := w.store.FinalizeOrder(ctx, event.EventID, event.OrderID, "FAILED"); dbErr != nil {
				w.logger.Error("failed to persist FAILED order state on poison pill",
					"eventId", event.EventID,
					"orderId", event.OrderID,
					"error", dbErr,
				)
			}
		} else {
			// Release PROCESSING claim on transient failure so SQS retries can re-claim it.
			if relErr := w.store.ReleaseClaim(ctx, event.EventID); relErr != nil {
				w.logger.Warn("failed to release processing claim after transient error",
					"eventId", event.EventID,
					"error", relErr,
				)
			}
		}
		return fmt.Errorf("charge order=%s correlationId=%s: %w", event.OrderID, event.CorrelationID, err)
	}

	if err := w.store.FinalizeOrder(ctx, event.EventID, event.OrderID, "PAID"); err != nil {
		return fmt.Errorf("persist payment state order=%s: %w", event.OrderID, err)
	}

	if err := w.queue.DeleteMessage(ctx, msg.ReceiptHandle); err != nil {
		return fmt.Errorf("delete sqs message=%s: %w", msg.MessageID, err)
	}

	w.logger.Info("payment processed and order marked PAID",
		"messageId", msg.MessageID,
		"eventId", event.EventID,
		"orderId", event.OrderID,
		"correlationId", event.CorrelationID,
		"amountCents", event.AmountCents,
		"currency", event.Currency,
	)

	return nil
}

func decodeOrderCreated(rawBody string) (OrderCreatedEvent, error) {
	direct, directErr := unmarshalEvent(rawBody)
	if directErr == nil && direct.OrderID != "" {
		return normalizeAndValidate(direct)
	}

	// Support SNS envelope when RawMessageDelivery is disabled.
	var snsEnvelope struct {
		Message string `json:"Message"`
	}
	if err := json.Unmarshal([]byte(rawBody), &snsEnvelope); err != nil || snsEnvelope.Message == "" {
		return OrderCreatedEvent{}, errors.New("invalid OrderCreated event payload")
	}

	inner, err := unmarshalEvent(snsEnvelope.Message)
	if err != nil || inner.OrderID == "" {
		return OrderCreatedEvent{}, errors.New("invalid OrderCreated inner SNS message")
	}
	return normalizeAndValidate(inner)
}

func unmarshalEvent(raw string) (OrderCreatedEvent, error) {
	var event OrderCreatedEvent
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&event); err != nil {
		return OrderCreatedEvent{}, err
	}
	return event, nil
}

func normalizeAndValidate(event OrderCreatedEvent) (OrderCreatedEvent, error) {
	if event.EventType != "OrderCreated" {
		return OrderCreatedEvent{}, errors.New("invalid OrderCreated eventType: must be 'OrderCreated'")
	}
	if !uuidRegex.MatchString(event.EventID) {
		return OrderCreatedEvent{}, errors.New("invalid OrderCreated eventId: must be a valid UUID")
	}
	if !uuidRegex.MatchString(event.OrderID) {
		return OrderCreatedEvent{}, errors.New("invalid OrderCreated orderId: must be a valid UUID")
	}
	if event.CustomerID != "" && !uuidRegex.MatchString(event.CustomerID) {
		return OrderCreatedEvent{}, errors.New("invalid OrderCreated customerId: must be a valid UUID")
	}
	if event.CorrelationID != "" && !uuidRegex.MatchString(event.CorrelationID) {
		return OrderCreatedEvent{}, errors.New("invalid OrderCreated correlationId: must be a valid UUID")
	}

	cents, err := parseDecimalToCents(event.Amount.String())
	if err != nil || cents <= 0 {
		return OrderCreatedEvent{}, errors.New("invalid OrderCreated amount: must be a positive decimal")
	}
	event.AmountCents = cents

	if !currencyRegex.MatchString(event.Currency) {
		return OrderCreatedEvent{}, errors.New("invalid OrderCreated currency: must be 3 uppercase ASCII letters")
	}
	return event, nil
}

// parseDecimalToCents converts a decimal JSON number string (e.g. "125.50") to exact integer cents.
func parseDecimalToCents(raw string) (int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.HasPrefix(raw, "-") {
		return 0, errors.New("negative or empty amount")
	}
	parts := strings.Split(raw, ".")
	if len(parts) > 2 {
		return 0, errors.New("invalid decimal format")
	}
	whole, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || whole < 0 {
		return 0, errors.New("invalid whole amount")
	}
	var frac int64
	if len(parts) == 2 {
		fracStr := parts[1]
		if len(fracStr) > 2 {
			return 0, errors.New("amount exceeds 2 decimal places")
		}
		if len(fracStr) == 1 {
			fracStr += "0"
		}
		if fracStr != "" {
			frac, err = strconv.ParseInt(fracStr, 10, 64)
			if err != nil || frac < 0 {
				return 0, errors.New("invalid fractional amount")
			}
		}
	}
	return whole*100 + frac, nil
}

func computeBackoff(base time.Duration, attempt int, maxWait time.Duration) time.Duration {
	wait := base
	for i := 1; i < attempt && wait < maxWait; i++ {
		wait *= 2
	}
	if wait > maxWait {
		wait = maxWait
	}
	jitterRange := wait / 4
	if jitterRange <= 0 {
		return wait
	}
	return wait + time.Duration(rand.Int64N(int64(jitterRange)))
}
