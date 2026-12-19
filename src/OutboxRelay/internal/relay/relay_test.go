package relay

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

type fakeStore struct {
	records        []OutboxRecord
	markedIDs      []string
	failedIDs      []string
	quarantinedIDs []string
	claimErr       error
	markErr        error
}

func (s *fakeStore) ClaimBatch(_ context.Context, limit int, _ time.Duration) ([]OutboxRecord, error) {
	if s.claimErr != nil {
		return nil, s.claimErr
	}
	if len(s.records) > limit {
		return s.records[:limit], nil
	}
	return s.records, nil
}

func (s *fakeStore) MarkPublished(_ context.Context, ids []string) error {
	if s.markErr != nil {
		return s.markErr
	}
	s.markedIDs = append(s.markedIDs, ids...)
	return nil
}

func (s *fakeStore) MarkFailed(_ context.Context, id string, _ string, _ int) error {
	s.failedIDs = append(s.failedIDs, id)
	return nil
}

func (s *fakeStore) Quarantine(_ context.Context, id string, _ string) error {
	s.quarantinedIDs = append(s.quarantinedIDs, id)
	return nil
}

type publishedCall struct {
	record        OutboxRecord
	correlationID string
}

type fakePublisher struct {
	calls  []publishedCall
	failOn string
}

func (p *fakePublisher) Publish(_ context.Context, record OutboxRecord, correlationID string) error {
	if p.failOn == record.ID {
		return errors.New("sns unavailable")
	}
	p.calls = append(p.calls, publishedCall{record: record, correlationID: correlationID})
	return nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestRunOnce_PublishesBatchAndPropagatesCorrelationID(t *testing.T) {
	store := &fakeStore{
		records: []OutboxRecord{
			{
				ID:            "outbox-1",
				AggregateType: "Order",
				AggregateID:   "order-1",
				EventType:     "OrderCreated",
				Payload:       []byte(`{"orderId":"order-1","correlationId":"11111111-1111-1111-1111-111111111111"}`),
				CreatedAt:     time.Now().UTC(),
			},
			{
				ID:            "outbox-2",
				AggregateType: "Order",
				AggregateID:   "order-2",
				EventType:     "OrderCreated",
				Payload:       []byte(`{"orderId":"order-2","correlationId":"22222222-2222-2222-2222-222222222222"}`),
				CreatedAt:     time.Now().UTC(),
			},
		},
	}
	pub := &fakePublisher{}
	r := NewRelay(store, pub, discardLogger(), 10)

	count, err := r.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if count != 2 || len(store.markedIDs) != 2 {
		t.Fatalf("expected 2 published & marked events, got count=%d marked=%v", count, store.markedIDs)
	}
	if pub.calls[0].correlationID != "11111111-1111-1111-1111-111111111111" || pub.calls[1].correlationID != "22222222-2222-2222-2222-222222222222" {
		t.Fatalf("unexpected correlation IDs: %+v", pub.calls)
	}
}

func TestRunOnce_EmptyOutboxMarksNothing(t *testing.T) {
	store := &fakeStore{}
	r := NewRelay(store, &fakePublisher{}, discardLogger(), 10)

	count, err := r.RunOnce(context.Background())
	if err != nil || count != 0 || len(store.markedIDs) != 0 {
		t.Fatalf("expected noop, got count=%d err=%v marked=%v", count, err, store.markedIDs)
	}
}

func TestRunOnce_PartialPublishFailureMarksFailedAndContinuesBatch(t *testing.T) {
	store := &fakeStore{
		records: []OutboxRecord{
			{ID: "outbox-1", EventType: "OrderCreated", Payload: []byte(`{"correlationId":"11111111-1111-1111-1111-111111111111"}`)},
			{ID: "outbox-2", EventType: "OrderCreated", Payload: []byte(`{"correlationId":"22222222-2222-2222-2222-222222222222"}`)},
			{ID: "outbox-3", EventType: "OrderCreated", Payload: []byte(`{"correlationId":"33333333-3333-3333-3333-333333333333"}`)},
		},
	}
	pub := &fakePublisher{failOn: "outbox-2"}
	r := NewRelay(store, pub, discardLogger(), 10)

	count, err := r.RunOnce(context.Background())
	if !errors.Is(err, ErrPublishFailed) {
		t.Fatalf("expected ErrPublishFailed, got %v", err)
	}
	if count != 2 || len(store.markedIDs) != 2 {
		t.Fatalf("expected outbox-1 and outbox-3 published without HOL blocking, got count=%d marked=%v", count, store.markedIDs)
	}
	if len(store.failedIDs) != 1 || store.failedIDs[0] != "outbox-2" {
		t.Fatalf("expected outbox-2 marked failed, got %v", store.failedIDs)
	}
}

func TestRunOnce_InvalidPayloadQuarantinesWithoutBlockingHealthyRecords(t *testing.T) {
	store := &fakeStore{
		records: []OutboxRecord{
			{ID: "outbox-bad", EventType: "OrderCreated", Payload: []byte(`{bad json`)},
			{ID: "outbox-ok", EventType: "OrderCreated", Payload: []byte(`{"correlationId":"11111111-1111-1111-1111-111111111111"}`)},
		},
	}
	pub := &fakePublisher{}
	r := NewRelay(store, pub, discardLogger(), 10)

	count, err := r.RunOnce(context.Background())
	if !errors.Is(err, ErrInvalidOutboxRecord) {
		t.Fatalf("expected ErrInvalidOutboxRecord, got %v", err)
	}
	if len(store.quarantinedIDs) != 1 || store.quarantinedIDs[0] != "outbox-bad" {
		t.Fatalf("expected outbox-bad quarantined, got %v", store.quarantinedIDs)
	}
	if count != 1 || len(pub.calls) != 1 || pub.calls[0].record.ID != "outbox-ok" {
		t.Fatalf("expected healthy record to publish despite poison pill, got count=%d calls=%+v", count, pub.calls)
	}
}

func TestComputeBackoff_CapsAndAddsJitter(t *testing.T) {
	base := 100 * time.Millisecond
	maxWait := 500 * time.Millisecond

	w := computeBackoff(base, 10, maxWait)
	if w < maxWait || w > maxWait+maxWait/4 {
		t.Fatalf("expected backoff within [%v, %v], got %v", maxWait, maxWait+maxWait/4, w)
	}
}

type permanentErrPublisher struct{}

func (permanentErrPublisher) Publish(_ context.Context, _ OutboxRecord, _ string) error {
	return errors.New("api error InvalidParameter: topic arn malformed")
}

func TestRunOnce_PermanentPublishErrorQuarantinesImmediately(t *testing.T) {
	store := &fakeStore{
		records: []OutboxRecord{
			{ID: "outbox-perm", EventType: "OrderCreated", Payload: []byte(`{"correlationId":"11111111-1111-1111-1111-111111111111"}`)},
		},
	}
	r := NewRelay(store, permanentErrPublisher{}, discardLogger(), 10)

	_, err := r.RunOnce(context.Background())
	if !errors.Is(err, ErrPublishFailed) {
		t.Fatalf("expected ErrPublishFailed, got %v", err)
	}
	if len(store.quarantinedIDs) != 1 || store.quarantinedIDs[0] != "outbox-perm" {
		t.Fatalf("expected immediate quarantine on permanent error, got quarantined=%v failed=%v", store.quarantinedIDs, store.failedIDs)
	}
	if len(store.failedIDs) != 0 {
		t.Fatalf("did not expect retryable MarkFailed on permanent error, got %v", store.failedIDs)
	}
}
