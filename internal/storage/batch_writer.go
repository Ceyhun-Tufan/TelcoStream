package storage

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"telco-stream/internal/domain"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	DefaultBatchSize       = 1000
	DefaultFlushInterval   = 5 * time.Second
	DefaultChannelCapacity = 10000
	DefaultMaxRetries      = 3
	DefaultRetryBaseDelay  = 100 * time.Millisecond
	DefaultFlushTimeout    = 10 * time.Second
)

// BatchPersister abstracts bulk persistence so BatchWriter can be unit-tested without PostgreSQL.
type BatchPersister interface {
	InsertBatch(ctx context.Context, events []domain.CDREvent) error
}

// PostgresPersister writes CDR batches using PostgreSQL's binary COPY protocol via pgx.CopyFrom.
type PostgresPersister struct {
	pool *pgxpool.Pool
}

func NewPostgresPersister(pool *pgxpool.Pool) *PostgresPersister {
	return &PostgresPersister{pool: pool}
}

func (p *PostgresPersister) InsertBatch(ctx context.Context, events []domain.CDREvent) error {
	if len(events) == 0 {
		return nil
	}

	columns := []string{
		"event_id",
		"subscriber_id",
		"data_used_mb",
		"cell_tower_id",
		"event_timestamp",
	}

	rows := pgx.CopyFromSlice(len(events), func(i int) ([]any, error) {
		e := events[i]
		return []any{
			e.EventID,
			e.SubscriberID,
			e.DataUsedMB,
			e.CellTowerID,
			e.Timestamp,
		}, nil
	})

	_, err := p.pool.CopyFrom(ctx, pgx.Identifier{"cdr_events"}, columns, rows)
	if err != nil {
		return fmt.Errorf("pgx copyfrom cdr_events failed: %w", err)
	}
	return nil
}

// BatchWriterConfig configures micro-batching thresholds and retry limits.
type BatchWriterConfig struct {
	BatchSize       int
	FlushInterval   time.Duration
	ChannelCapacity int
	MaxRetries      int
	RetryBaseDelay  time.Duration
	FlushTimeout    time.Duration
	OnFlush         func(batchSize int, duration time.Duration, err error)
}

func (c BatchWriterConfig) withDefaults() BatchWriterConfig {
	if c.BatchSize <= 0 {
		c.BatchSize = DefaultBatchSize
	}
	if c.FlushInterval <= 0 {
		c.FlushInterval = DefaultFlushInterval
	}
	if c.ChannelCapacity <= 0 {
		c.ChannelCapacity = DefaultChannelCapacity
	}
	if c.MaxRetries <= 0 {
		c.MaxRetries = DefaultMaxRetries
	}
	if c.RetryBaseDelay <= 0 {
		c.RetryBaseDelay = DefaultRetryBaseDelay
	}
	if c.FlushTimeout <= 0 {
		c.FlushTimeout = DefaultFlushTimeout
	}
	return c
}

// BatchWriter buffers CDR events in memory and flushes them in micro-batches
// whenever BatchSize is reached, FlushInterval elapses, or Close is called.
type BatchWriter struct {
	persister BatchPersister
	cfg       BatchWriterConfig
	events    chan domain.CDREvent
	done      chan struct{}
	closeOnce sync.Once
}

func NewBatchWriter(persister BatchPersister, cfg BatchWriterConfig) *BatchWriter {
	cfg = cfg.withDefaults()
	bw := &BatchWriter{
		persister: persister,
		cfg:       cfg,
		events:    make(chan domain.CDREvent, cfg.ChannelCapacity),
		done:      make(chan struct{}),
	}
	go bw.run()
	return bw
}

// Add enqueues a CDR event for batched persistence. Blocks when the buffer channel
// is full (backpressure) unless ctx is cancelled. Must not be called after Close.
func (bw *BatchWriter) Add(ctx context.Context, event domain.CDREvent) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	select {
	case bw.events <- event:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops accepting new events, flushes any remaining buffered records, and waits for completion.
func (bw *BatchWriter) Close() {
	bw.closeOnce.Do(func() {
		close(bw.events)
	})
	<-bw.done
}

func (bw *BatchWriter) run() {
	defer close(bw.done)

	ticker := time.NewTicker(bw.cfg.FlushInterval)
	defer ticker.Stop()

	buf := make([]domain.CDREvent, 0, bw.cfg.BatchSize)

	flush := func() {
		if len(buf) == 0 {
			return
		}
		batch := buf
		buf = make([]domain.CDREvent, 0, bw.cfg.BatchSize)
		bw.flushWithRetry(batch)
	}

	for {
		select {
		case event, ok := <-bw.events:
			if !ok {
				flush()
				return
			}
			buf = append(buf, event)
			if len(buf) >= bw.cfg.BatchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (bw *BatchWriter) flushWithRetry(batch []domain.CDREvent) {
	start := time.Now()
	var lastErr error

	for attempt := 0; attempt < bw.cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			delay := bw.cfg.RetryBaseDelay << (attempt - 1)
			time.Sleep(delay)
		}

		ctx, cancel := context.WithTimeout(context.Background(), bw.cfg.FlushTimeout)
		err := bw.persister.InsertBatch(ctx, batch)
		cancel()

		if err == nil {
			if bw.cfg.OnFlush != nil {
				bw.cfg.OnFlush(len(batch), time.Since(start), nil)
			}
			return
		}
		lastErr = err
		log.Printf("batch flush attempt %d/%d failed (size=%d): %v", attempt+1, bw.cfg.MaxRetries, len(batch), err)
	}

	log.Printf("dropping batch of %d CDR events after %d failed attempts: %v", len(batch), bw.cfg.MaxRetries, lastErr)
	if bw.cfg.OnFlush != nil {
		bw.cfg.OnFlush(len(batch), time.Since(start), lastErr)
	}
}
