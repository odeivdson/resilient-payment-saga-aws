package relay

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

type fakeBatchTx struct {
	records     []OutboxRecord
	markedIDs   []string
	committed   bool
	rolledBack  bool
	fetchErr    error
	markErr     error
	commitErr   error
}

func (f *fakeBatchTx) FetchUnpublished(_ context.Context, limit int) ([]OutboxRecord, error) {
	if f.fetchErr != nil {
		return nil, f.fetchErr
	}
	if len(f.records) > limit {
		return f.records[:limit], nil
	}
	return f.records, nil
}

func (f *fakeBatchTx) MarkPublished(_ context.Context, ids []string) error {
	if f.markErr != nil {
		return f.markErr
	}
	f.markedIDs = append(f.markedIDs, ids...)
	return nil
}

func (f *fakeBatchTx) Commit(_ context.Context) error {
	if f.commitErr != nil {
		return f.commitErr
	}
	f.committed = true
	return nil
}

func (f *fakeBatchTx) Rollback(_ context.Context) error {
	f.rolledBack = true
	return nil
}

type fakeStore struct {
	tx  *fakeBatchTx
	err error
}

func (s *fakeStore) BeginBatch(_ context.Context) (OutboxBatchTx, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.tx, nil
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
	tx := &fakeBatchTx{
		records: []OutboxRecord{
			{
				ID:            "outbox-1",
				AggregateType: "Order",
				AggregateID:   "order-1",
				EventType:     "OrderCreated",
				Payload:       []byte(`{"orderId":"order-1","correlationId":"corr-123"}`),
				CreatedAt:     time.Now().UTC(),
			},
			{
				ID:            "outbox-2",
				AggregateType: "Order",
				AggregateID:   "order-2",
				EventType:     "OrderCreated",
				Payload:       []byte(`{"orderId":"order-2","correlationId":"corr-456"}`),
				CreatedAt:     time.Now().UTC(),
			},
		},
	}
	store := &fakeStore{tx: tx}
	pub := &fakePublisher{}
	r := NewRelay(store, pub, discardLogger(), 10)

	count, err := r.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 published events, got %d", count)
	}
	if !tx.committed {
		t.Fatalf("expected transaction to commit")
	}
	if len(tx.markedIDs) != 2 {
		t.Fatalf("expected 2 marked IDs, got %d", len(tx.markedIDs))
	}
	if pub.calls[0].correlationID != "corr-123" || pub.calls[1].correlationID != "corr-456" {
		t.Fatalf("unexpected correlation IDs: %+v", pub.calls)
	}
}

func TestRunOnce_EmptyOutboxCommitsNothing(t *testing.T) {
	tx := &fakeBatchTx{records: nil}
	r := NewRelay(&fakeStore{tx: tx}, &fakePublisher{}, discardLogger(), 10)

	count, err := r.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if count != 0 {
		t.Fatalf("expected 0 published events, got %d", count)
	}
	if tx.committed {
		t.Fatalf("did not expect commit for empty outbox")
	}
}

func TestRunOnce_PartialPublishFailureMarksOnlySucceeded(t *testing.T) {
	tx := &fakeBatchTx{
		records: []OutboxRecord{
			{ID: "outbox-1", EventType: "OrderCreated", Payload: []byte(`{"correlationId":"c1"}`)},
			{ID: "outbox-2", EventType: "OrderCreated", Payload: []byte(`{"correlationId":"c2"}`)},
		},
	}
	pub := &fakePublisher{failOn: "outbox-2"}
	r := NewRelay(&fakeStore{tx: tx}, pub, discardLogger(), 10)

	count, err := r.RunOnce(context.Background())
	if err == nil {
		t.Fatalf("expected error on second publish")
	}
	if count != 1 {
		t.Fatalf("expected 1 succeeded publish before failure, got %d", count)
	}
	if !tx.committed || len(tx.markedIDs) != 1 || tx.markedIDs[0] != "outbox-1" {
		t.Fatalf("expected only outbox-1 marked & committed, got marked=%v committed=%v", tx.markedIDs, tx.committed)
	}
	if !errors.Is(err, ErrPublishFailed) {
		t.Fatalf("expected ErrPublishFailed, got %v", err)
	}
}

func TestRunOnce_InvalidPayloadReturnsErrInvalidOutboxRecord(t *testing.T) {
	tx := &fakeBatchTx{
		records: []OutboxRecord{
			{ID: "outbox-bad", EventType: "OrderCreated", Payload: []byte(`{bad json`)},
		},
	}
	pub := &fakePublisher{}
	r := NewRelay(&fakeStore{tx: tx}, pub, discardLogger(), 10)

	count, err := r.RunOnce(context.Background())
	if !errors.Is(err, ErrInvalidOutboxRecord) {
		t.Fatalf("expected ErrInvalidOutboxRecord, got %v", err)
	}
	if count != 0 || len(pub.calls) != 0 {
		t.Fatalf("expected 0 published events on invalid payload")
	}
}
