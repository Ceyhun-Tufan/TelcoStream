package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"telco-stream/internal/domain"
)

type mockPersister struct {
	mu           sync.Mutex
	batches      [][]domain.CDREvent
	failAttempts int
	calls        int
	err          error
}

func (m *mockPersister) InsertBatch(_ context.Context, events []domain.CDREvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	if m.failAttempts > 0 {
		m.failAttempts--
		return m.err
	}
	cp := make([]domain.CDREvent, len(events))
	copy(cp, events)
	m.batches = append(m.batches, cp)
	return nil
}

func (m *mockPersister) totalRecords() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	total := 0
	for _, b := range m.batches {
		total += len(b)
	}
	return total
}

func (m *mockPersister) batchCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.batches)
}

func TestBatchWriter_FlushesOnBatchSizeAndShutdown(t *testing.T) {
	persister := &mockPersister{}
	bw := NewBatchWriter(persister, BatchWriterConfig{
		BatchSize:     10,
		FlushInterval: 10 * time.Second, // long ticker so size + shutdown trigger flushes
	})

	ctx := context.Background()
	for i := 0; i < 25; i++ {
		if err := bw.Add(ctx, domain.CDREvent{
			EventID:      fmt.Sprintf("evt-%d", i),
			SubscriberID: "5321112233",
			DataUsedMB:   10,
			CellTowerID:  "IST-01",
			Timestamp:    time.Now().UTC(),
		}); err != nil {
			t.Fatalf("Add failed: %v", err)
		}
	}

	bw.Close()

	if got := persister.totalRecords(); got != 25 {
		t.Fatalf("expected 25 persisted records, got %d", got)
	}
	if got := persister.batchCount(); got != 3 {
		t.Fatalf("expected 3 batches (10 + 10 + 5), got %d", got)
	}
}

func TestBatchWriter_FlushesOnTicker(t *testing.T) {
	persister := &mockPersister{}
	bw := NewBatchWriter(persister, BatchWriterConfig{
		BatchSize:     1000,
		FlushInterval: 40 * time.Millisecond,
	})
	defer bw.Close()

	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := bw.Add(ctx, domain.CDREvent{EventID: fmt.Sprintf("t-%d", i), SubscriberID: "532", DataUsedMB: 5}); err != nil {
			t.Fatalf("Add failed: %v", err)
		}
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if persister.totalRecords() == 3 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected ticker to flush 3 records, got %d", persister.totalRecords())
}

func TestBatchWriter_RetriesTransientError(t *testing.T) {
	persister := &mockPersister{
		failAttempts: 2,
		err:          errors.New("temporary db outage"),
	}
	bw := NewBatchWriter(persister, BatchWriterConfig{
		BatchSize:      2,
		FlushInterval:  10 * time.Second,
		MaxRetries:     3,
		RetryBaseDelay: 5 * time.Millisecond,
	})

	ctx := context.Background()
	_ = bw.Add(ctx, domain.CDREvent{EventID: "r-1", SubscriberID: "532", DataUsedMB: 10})
	_ = bw.Add(ctx, domain.CDREvent{EventID: "r-2", SubscriberID: "532", DataUsedMB: 10})
	bw.Close()

	if got := persister.totalRecords(); got != 2 {
		t.Fatalf("expected 2 records persisted after retry, got %d", got)
	}
	if persister.calls != 3 {
		t.Fatalf("expected 3 total InsertBatch calls (2 failures + 1 success), got %d", persister.calls)
	}
}

func TestBatchWriter_ConcurrentAdds(t *testing.T) {
	persister := &mockPersister{}
	bw := NewBatchWriter(persister, BatchWriterConfig{
		BatchSize:     50,
		FlushInterval: 100 * time.Millisecond,
	})

	const goroutines = 10
	const perGoroutine = 25

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx := context.Background()
			for i := 0; i < perGoroutine; i++ {
				_ = bw.Add(ctx, domain.CDREvent{
					EventID:      fmt.Sprintf("g%d-%d", id, i),
					SubscriberID: "532",
					DataUsedMB:   1,
				})
			}
		}(g)
	}

	wg.Wait()
	bw.Close()

	expected := goroutines * perGoroutine
	if got := persister.totalRecords(); got != expected {
		t.Fatalf("expected %d records, got %d", expected, got)
	}
}
