package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
)

const (
	testEventID    = "11111111-1111-1111-1111-111111111111"
	testCorrID     = "22222222-2222-2222-2222-222222222222"
	testOrderID    = "33333333-3333-3333-3333-333333333333"
	testCustomerID = "44444444-4444-4444-4444-444444444444"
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

func (q *fakeQueue) ChangeMessageVisibility(_ context.Context, _ string, _ int32) error {
	return nil
}

type fakePaymentStore struct {
	processed map[string]string
	err       error
}

func newFakePaymentStore() *fakePaymentStore {
	return &fakePaymentStore{processed: make(map[string]string)}
}

func (s *fakePaymentStore) TryClaimMessage(_ context.Context, messageID, orderID string) (ClaimOutcome, error) {
	if s.err != nil {
		return ClaimInProgress, s.err
	}
	if val, exists := s.processed[messageID]; exists {
		if val == orderID+":PROCESSING" {
			return ClaimInProgress, nil
		}
		if val == orderID+":FAILED" {
			return ClaimAlreadyFailed, nil
		}
		return ClaimAlreadyPaid, nil
	}
	s.processed[messageID] = orderID + ":PROCESSING"
	return ClaimAcquired, nil
}

func (s *fakePaymentStore) FinalizeOrder(_ context.Context, messageID, orderID, status string) error {
	if s.err != nil {
		return s.err
	}
	s.processed[messageID] = orderID + ":" + status
	return nil
}

func (s *fakePaymentStore) ReleaseClaim(_ context.Context, messageID string) error {
	if s.err != nil {
		return s.err
	}
	delete(s.processed, messageID)
	return nil
}

type spyGateway struct {
	calls int
	inner PaymentGateway
}

func (g *spyGateway) Charge(ctx context.Context, event OrderCreatedEvent) error {
	g.calls++
	return g.inner.Charge(ctx, event)
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestProcessMessage_HappyPathMarksPaidAndDeletesMessage(t *testing.T) {
	queue := &fakeQueue{}
	store := newFakePaymentStore()
	gw := &spyGateway{inner: NewSimulatedGateway()}
	w := NewWorker(queue, store, gw, discardLogger())

	body := `{"eventId":"` + testEventID + `","eventType":"OrderCreated","correlationId":"` + testCorrID + `","orderId":"` + testOrderID + `","customerId":"` + testCustomerID + `","amount":100.50,"currency":"CAD"}`
	err := w.ProcessMessage(context.Background(), QueueMessage{
		MessageID:     "sqs-1",
		ReceiptHandle: "rh-1",
		Body:          body,
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if gw.calls != 1 {
		t.Fatalf("expected 1 gateway charge call, got %d", gw.calls)
	}
	if store.processed[testEventID] != testOrderID+":PAID" {
		t.Fatalf("expected PAID, got %q", store.processed[testEventID])
	}
	if len(queue.deletedHandles) != 1 || queue.deletedHandles[0] != "rh-1" {
		t.Fatalf("expected message rh-1 to be deleted, got %v", queue.deletedHandles)
	}
}

func TestProcessMessage_DuplicateEventSkipsChargeAndDeletesMessage(t *testing.T) {
	queue := &fakeQueue{}
	store := newFakePaymentStore()
	store.processed[testEventID] = testOrderID + ":PAID"
	gw := &spyGateway{inner: NewSimulatedGateway()}
	w := NewWorker(queue, store, gw, discardLogger())

	body := `{"eventId":"` + testEventID + `","eventType":"OrderCreated","correlationId":"` + testCorrID + `","orderId":"` + testOrderID + `","customerId":"` + testCustomerID + `","amount":42.00,"currency":"USD"}`
	err := w.ProcessMessage(context.Background(), QueueMessage{
		MessageID:     "sqs-dup",
		ReceiptHandle: "rh-dup",
		Body:          body,
	})
	if err != nil {
		t.Fatalf("expected no error on duplicate, got %v", err)
	}
	if gw.calls != 0 {
		t.Fatalf("expected 0 gateway charge calls on duplicate to prevent double-charge, got %d", gw.calls)
	}
	if len(queue.deletedHandles) != 1 || queue.deletedHandles[0] != "rh-dup" {
		t.Fatalf("expected duplicate message to be deleted from SQS, got %v", queue.deletedHandles)
	}
}

func TestProcessMessage_ConcurrentClaimInProgressSkipsChargeAndKeepsInQueue(t *testing.T) {
	queue := &fakeQueue{}
	store := newFakePaymentStore()
	store.processed[testEventID] = testOrderID + ":PROCESSING"
	gw := &spyGateway{inner: NewSimulatedGateway()}
	w := NewWorker(queue, store, gw, discardLogger())

	body := `{"eventId":"` + testEventID + `","eventType":"OrderCreated","correlationId":"` + testCorrID + `","orderId":"` + testOrderID + `","customerId":"` + testCustomerID + `","amount":42.00,"currency":"USD"}`
	err := w.ProcessMessage(context.Background(), QueueMessage{
		MessageID:     "sqs-inflight",
		ReceiptHandle: "rh-inflight",
		Body:          body,
	})
	if err == nil {
		t.Fatalf("expected error while message is already PROCESSING")
	}
	if gw.calls != 0 {
		t.Fatalf("expected 0 gateway calls when claim is already held, got %d", gw.calls)
	}
	if len(queue.deletedHandles) != 0 {
		t.Fatalf("in-flight message must NOT be deleted")
	}
}

func TestProcessMessage_PoisonPillMarksFailedAndLeavesMessageInQueueForDLQ(t *testing.T) {
	queue := &fakeQueue{}
	store := newFakePaymentStore()
	w := NewWorker(queue, store, NewSimulatedGateway(), discardLogger())

	body := `{"eventId":"` + testEventID + `","eventType":"OrderCreated","correlationId":"` + testCorrID + `","orderId":"` + testOrderID + `","customerId":"` + testCustomerID + `","amount":666.66,"currency":"USD"}`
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
	if store.processed[testEventID] != testOrderID+":FAILED" {
		t.Fatalf("expected order recorded as FAILED on poison pill, got %q", store.processed[testEventID])
	}

	// Simulate SQS redelivery of the same poison pill: must NOT be deleted so maxReceiveCount routes it to DLQ.
	retryErr := w.ProcessMessage(context.Background(), QueueMessage{
		MessageID:     "sqs-poison-retry",
		ReceiptHandle: "rh-poison-retry",
		Body:          body,
	})
	if !errors.Is(retryErr, ErrPoisonPill) {
		t.Fatalf("expected ErrPoisonPill on redelivery of FAILED poison pill, got %v", retryErr)
	}
	if len(queue.deletedHandles) != 0 {
		t.Fatalf("redelivered poison pill must NOT be deleted before DLQ redrive")
	}
}

func TestProcessMessage_TransientFailureRetriesSucceedsAndCleansUpGatewayMap(t *testing.T) {
	queue := &fakeQueue{}
	store := newFakePaymentStore()
	gw := NewSimulatedGateway()
	w := NewWorker(queue, store, gw, discardLogger())

	body := `{"eventId":"` + testEventID + `","eventType":"OrderCreated","correlationId":"` + testCorrID + `","orderId":"` + testOrderID + `","customerId":"` + testCustomerID + `","amount":503.00,"currency":"USD"}`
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
	if len(gw.attempts) != 0 {
		t.Fatalf("expected attempts map cleaned up after retry completion, got %d entries", len(gw.attempts))
	}
}

func TestProcessMessage_InvalidContractPayloadsLeaveMessageInQueue(t *testing.T) {
	invalidBodies := []string{
		`{not valid json`,
		`{"eventType":"OrderCreated","orderId":"` + testOrderID + `","amount":10.00,"currency":"USD"}`,                                      // missing eventId
		`{"eventId":"` + testEventID + `","eventType":"OtherEvent","orderId":"` + testOrderID + `","amount":10.00,"currency":"USD"}`,      // wrong eventType
		`{"eventId":"` + testEventID + `","eventType":"OrderCreated","orderId":"not-a-uuid","amount":10.00,"currency":"USD"}`,             // invalid orderId UUID
		`{"eventId":"` + testEventID + `","eventType":"OrderCreated","orderId":"` + testOrderID + `","amount":10.00,"currency":"usd"}`,    // lowercase currency
		`{"eventId":"` + testEventID + `","eventType":"OrderCreated","orderId":"` + testOrderID + `","amount":10.123,"currency":"USD"}`,   // >2 decimals
	}

	for _, body := range invalidBodies {
		queue := &fakeQueue{}
		store := newFakePaymentStore()
		w := NewWorker(queue, store, NewSimulatedGateway(), discardLogger())

		err := w.ProcessMessage(context.Background(), QueueMessage{
			MessageID:     "sqs-bad",
			ReceiptHandle: "rh-bad",
			Body:          body,
		})
		if err == nil {
			t.Fatalf("expected error for invalid body: %s", body)
		}
		if len(queue.deletedHandles) != 0 {
			t.Fatalf("invalid message must NOT be deleted: %s", body)
		}
	}
}

func TestProcessMessage_UnwrapsSNSEnvelope(t *testing.T) {
	queue := &fakeQueue{}
	store := newFakePaymentStore()
	w := NewWorker(queue, store, NewSimulatedGateway(), discardLogger())

	inner := `{"eventId":"` + testEventID + `","eventType":"OrderCreated","correlationId":"` + testCorrID + `","orderId":"` + testOrderID + `","customerId":"` + testCustomerID + `","amount":25.00,"currency":"USD"}`
	envelopeBytes, _ := json.Marshal(map[string]string{"Message": inner})

	err := w.ProcessMessage(context.Background(), QueueMessage{
		MessageID:     "sqs-sns",
		ReceiptHandle: "rh-sns",
		Body:          string(envelopeBytes),
	})
	if err != nil {
		t.Fatalf("expected SNS envelope to unwrap cleanly, got %v", err)
	}
	if store.processed[testEventID] != testOrderID+":PAID" {
		t.Fatalf("expected PAID, got %q", store.processed[testEventID])
	}
}

func TestParseDecimalToCents_ExactArithmeticAndEdgeCases(t *testing.T) {
	cases := map[string]int64{
		"1":       100,
		"10.5":    1050,
		"125.50":  12550,
		"125.500": 12550,
		"1e2":     10000,
		"666.66":  66666,
		"0.01":    1,
	}
	for input, want := range cases {
		got, err := parseDecimalToCents(input)
		if err != nil || got != want {
			t.Fatalf("parseDecimalToCents(%q) = (%d, %v), want (%d, nil)", input, got, err, want)
		}
	}

	for _, bad := range []string{"", "0", "-1.00", "10.123", "99999999999999999999999"} {
		if _, err := parseDecimalToCents(bad); err == nil {
			t.Fatalf("expected error for %q, got nil", bad)
		}
	}
}
