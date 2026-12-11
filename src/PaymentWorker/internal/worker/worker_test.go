package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
)

type fakeQueue struct {
	deletedHandles []string
	deleteErr      error
}

func (q *fakeQueue) ReceiveMessages(_ context.Context) ([]QueueMessage, error) {
	return nil, nil
}

func (q *fakeQueue) DeleteMessage(_ context.Context, receiptHandle string) error {
	if q.deleteErr != nil {
		return q.deleteErr
	}
	q.deletedHandles = append(q.deletedHandles, receiptHandle)
	return nil
}

type fakePaymentStore struct {
	processed map[string]string
	err       error
}

func newFakePaymentStore() *fakePaymentStore {
	return &fakePaymentStore{processed: make(map[string]string)}
}

func (s *fakePaymentStore) CompleteOrderIdempotently(_ context.Context, messageID, orderID, status string) (bool, error) {
	if s.err != nil {
		return false, s.err
	}
	if _, exists := s.processed[messageID]; exists {
		return true, nil
	}
	s.processed[messageID] = orderID + ":" + status
	return false, nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestProcessMessage_HappyPathMarksPaidAndDeletesMessage(t *testing.T) {
	queue := &fakeQueue{}
	store := newFakePaymentStore()
	gw := NewSimulatedGateway()
	w := NewWorker(queue, store, gw, discardLogger())

	body := `{"eventId":"evt-1","eventType":"OrderCreated","correlationId":"corr-1","orderId":"ord-1","customerId":"cust-1","amount":100.50,"currency":"CAD"}`
	err := w.ProcessMessage(context.Background(), QueueMessage{
		MessageID:     "sqs-1",
		ReceiptHandle: "rh-1",
		Body:          body,
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if store.processed["evt-1"] != "ord-1:PAID" {
		t.Fatalf("expected ord-1:PAID, got %q", store.processed["evt-1"])
	}
	if len(queue.deletedHandles) != 1 || queue.deletedHandles[0] != "rh-1" {
		t.Fatalf("expected message rh-1 to be deleted, got %v", queue.deletedHandles)
	}
}

func TestProcessMessage_DuplicateEventIsIdempotentAndDeleted(t *testing.T) {
	queue := &fakeQueue{}
	store := newFakePaymentStore()
	store.processed["evt-dup"] = "ord-dup:PAID"
	w := NewWorker(queue, store, NewSimulatedGateway(), discardLogger())

	body := `{"eventId":"evt-dup","eventType":"OrderCreated","orderId":"ord-dup","amount":42.00,"currency":"USD"}`
	err := w.ProcessMessage(context.Background(), QueueMessage{
		MessageID:     "sqs-dup",
		ReceiptHandle: "rh-dup",
		Body:          body,
	})
	if err != nil {
		t.Fatalf("expected no error on duplicate, got %v", err)
	}
	if len(queue.deletedHandles) != 1 || queue.deletedHandles[0] != "rh-dup" {
		t.Fatalf("expected duplicate message to be deleted from SQS, got %v", queue.deletedHandles)
	}
}

func TestProcessMessage_PoisonPillLeavesMessageInQueueForDLQ(t *testing.T) {
	queue := &fakeQueue{}
	store := newFakePaymentStore()
	w := NewWorker(queue, store, NewSimulatedGateway(), discardLogger())

	body := `{"eventId":"evt-poison","eventType":"OrderCreated","orderId":"ord-poison","amount":666.66,"currency":"USD"}`
	err := w.ProcessMessage(context.Background(), QueueMessage{
		MessageID:     "sqs-poison",
		ReceiptHandle: "rh-poison",
		Body:          body,
	})
	if !errors.Is(err, ErrPoisonPill) {
		t.Fatalf("expected ErrPoisonPill, got %v", err)
	}
	if len(queue.deletedHandles) != 0 {
		t.Fatalf("poison pill must NOT be deleted so SQS can route to DLQ")
	}
	if len(store.processed) != 0 {
		t.Fatalf("poison pill must NOT be persisted as processed")
	}
}

func TestProcessMessage_TransientFailureRetriesAndSucceedsOnSecondAttempt(t *testing.T) {
	queue := &fakeQueue{}
	store := newFakePaymentStore()
	w := NewWorker(queue, store, NewSimulatedGateway(), discardLogger())

	body := `{"eventId":"evt-503","eventType":"OrderCreated","orderId":"ord-503","amount":503.00,"currency":"USD"}`
	msg := QueueMessage{MessageID: "sqs-503", ReceiptHandle: "rh-503", Body: body}

	firstErr := w.ProcessMessage(context.Background(), msg)
	if !errors.Is(firstErr, ErrTransientGateway) {
		t.Fatalf("expected ErrTransientGateway on first attempt, got %v", firstErr)
	}
	if len(queue.deletedHandles) != 0 {
		t.Fatalf("failed attempt must NOT delete message")
	}

	secondErr := w.ProcessMessage(context.Background(), msg)
	if secondErr != nil {
		t.Fatalf("expected success on retry, got %v", secondErr)
	}
	if len(queue.deletedHandles) != 1 {
		t.Fatalf("expected message deleted on successful retry")
	}
}

func TestProcessMessage_MalformedPayloadLeavesMessageInQueue(t *testing.T) {
	queue := &fakeQueue{}
	store := newFakePaymentStore()
	w := NewWorker(queue, store, NewSimulatedGateway(), discardLogger())

	err := w.ProcessMessage(context.Background(), QueueMessage{
		MessageID:     "sqs-bad",
		ReceiptHandle: "rh-bad",
		Body:          `{not valid json`,
	})
	if err == nil {
		t.Fatalf("expected error on malformed JSON")
	}
	if len(queue.deletedHandles) != 0 {
		t.Fatalf("malformed message must NOT be deleted")
	}
}

func TestProcessMessage_UnwrapsSNSEnvelope(t *testing.T) {
	queue := &fakeQueue{}
	store := newFakePaymentStore()
	w := NewWorker(queue, store, NewSimulatedGateway(), discardLogger())

	inner := `{"eventId":"evt-sns","eventType":"OrderCreated","correlationId":"corr-sns","orderId":"ord-sns","amount":25.00,"currency":"USD"}`
	envelopeBytes, _ := json.Marshal(map[string]string{"Message": inner})

	err := w.ProcessMessage(context.Background(), QueueMessage{
		MessageID:     "sqs-sns",
		ReceiptHandle: "rh-sns",
		Body:          string(envelopeBytes),
	})
	if err != nil {
		t.Fatalf("expected SNS envelope to unwrap cleanly, got %v", err)
	}
	if store.processed["evt-sns"] != "ord-sns:PAID" {
		t.Fatalf("expected ord-sns:PAID, got %q", store.processed["evt-sns"])
	}
}
