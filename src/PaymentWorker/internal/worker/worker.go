package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
)

var (
	ErrPoisonPill       = errors.New("permanent payment rejection (poison pill)")
	ErrTransientGateway = errors.New("transient payment gateway timeout")
)

type QueueMessage struct {
	MessageID     string
	ReceiptHandle string
	Body          string
}

type OrderCreatedEvent struct {
	EventID       string  `json:"eventId"`
	EventType     string  `json:"eventType"`
	CorrelationID string  `json:"correlationId"`
	OrderID       string  `json:"orderId"`
	CustomerID    string  `json:"customerId"`
	Amount        float64 `json:"amount"`
	Currency      string  `json:"currency"`
}

type QueueClient interface {
	ReceiveMessages(ctx context.Context) ([]QueueMessage, error)
	DeleteMessage(ctx context.Context, receiptHandle string) error
}

type PaymentStore interface {
	CompleteOrderIdempotently(ctx context.Context, messageID string, orderID string, status string) (alreadyProcessed bool, err error)
}

type PaymentGateway interface {
	Charge(ctx context.Context, event OrderCreatedEvent) error
}

// SimulatedGateway provides deterministic local/demo behavior for happy paths,
// transient failures (503.00), and poison pills (666.66).
type SimulatedGateway struct {
	mu       sync.Mutex
	attempts map[string]int
}

func NewSimulatedGateway() *SimulatedGateway {
	return &SimulatedGateway{attempts: make(map[string]int)}
}

func (g *SimulatedGateway) Charge(_ context.Context, event OrderCreatedEvent) error {
	if event.Amount == 666.66 {
		return ErrPoisonPill
	}
	if event.Amount == 503.00 {
		g.mu.Lock()
		g.attempts[event.OrderID]++
		attempt := g.attempts[event.OrderID]
		g.mu.Unlock()
		if attempt == 1 {
			return ErrTransientGateway
		}
	}
	return nil
}

type Worker struct {
	queue   QueueClient
	store   PaymentStore
	gateway PaymentGateway
	logger  *slog.Logger
}

func NewWorker(queue QueueClient, store PaymentStore, gateway PaymentGateway, logger *slog.Logger) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	return &Worker{
		queue:   queue,
		store:   store,
		gateway: gateway,
		logger:  logger,
	}
}

func (w *Worker) RunLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			w.logger.Info("payment worker shutting down")
			return
		}

		messages, err := w.queue.ReceiveMessages(ctx)
		if err != nil {
			if ctx.Err() == nil {
				w.logger.Error("failed to receive SQS messages", "error", err)
			}
			continue
		}

		for _, msg := range messages {
			if err := w.ProcessMessage(ctx, msg); err != nil {
				w.logger.Warn("message processing failed; leaving in queue for retry/DLQ",
					"messageId", msg.MessageID,
					"error", err,
				)
			}
		}
	}
}

func (w *Worker) ProcessMessage(ctx context.Context, msg QueueMessage) error {
	event, err := decodeOrderCreated(msg.Body)
	if err != nil {
		// Malformed payload is a poison pill: do NOT delete so SQS routes it to DLQ.
		return fmt.Errorf("decode payload: %w", err)
	}

	if err := w.gateway.Charge(ctx, event); err != nil {
		return fmt.Errorf("charge order=%s correlationId=%s: %w", event.OrderID, event.CorrelationID, err)
	}

	dedupKey := event.EventID
	if dedupKey == "" {
		dedupKey = msg.MessageID
	}

	alreadyProcessed, err := w.store.CompleteOrderIdempotently(ctx, dedupKey, event.OrderID, "PAID")
	if err != nil {
		return fmt.Errorf("persist payment state order=%s: %w", event.OrderID, err)
	}

	if err := w.queue.DeleteMessage(ctx, msg.ReceiptHandle); err != nil {
		return fmt.Errorf("delete sqs message=%s: %w", msg.MessageID, err)
	}

	if alreadyProcessed {
		w.logger.Info("duplicate message skipped idempotently",
			"messageId", msg.MessageID,
			"eventId", event.EventID,
			"orderId", event.OrderID,
			"correlationId", event.CorrelationID,
		)
	} else {
		w.logger.Info("payment processed and order marked PAID",
			"messageId", msg.MessageID,
			"eventId", event.EventID,
			"orderId", event.OrderID,
			"correlationId", event.CorrelationID,
			"amount", event.Amount,
			"currency", event.Currency,
		)
	}

	return nil
}

func decodeOrderCreated(rawBody string) (OrderCreatedEvent, error) {
	var direct OrderCreatedEvent
	if err := json.Unmarshal([]byte(rawBody), &direct); err == nil && direct.OrderID != "" {
		if err := validateOrderCreated(direct); err != nil {
			return OrderCreatedEvent{}, err
		}
		return direct, nil
	}

	// Support SNS envelope when RawMessageDelivery is disabled.
	var snsEnvelope struct {
		Message string `json:"Message"`
	}
	if err := json.Unmarshal([]byte(rawBody), &snsEnvelope); err != nil || snsEnvelope.Message == "" {
		return OrderCreatedEvent{}, errors.New("invalid OrderCreated event payload")
	}

	if err := json.Unmarshal([]byte(snsEnvelope.Message), &direct); err != nil || direct.OrderID == "" {
		return OrderCreatedEvent{}, errors.New("invalid OrderCreated inner SNS message")
	}
	if err := validateOrderCreated(direct); err != nil {
		return OrderCreatedEvent{}, err
	}
	return direct, nil
}

func validateOrderCreated(event OrderCreatedEvent) error {
	if event.Amount <= 0 {
		return errors.New("invalid OrderCreated amount: must be positive")
	}
	if len(event.Currency) != 3 {
		return errors.New("invalid OrderCreated currency: must be 3-letter ISO code")
	}
	return nil
}
