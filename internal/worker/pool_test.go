package worker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestPool_ProcessesAllJobsWithinConcurrencyLimit(t *testing.T) {
	const (
		workers   = 4
		totalJobs = 50
	)

	pool := NewPool(workers, 10)
	ctx := context.Background()
	pool.Start(ctx)

	var active atomic.Int32
	var maxActive atomic.Int32
	var completed atomic.Int32

	for i := 0; i < totalJobs; i++ {
		err := pool.Submit(ctx, func(_ context.Context) {
			cur := active.Add(1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(2 * time.Millisecond)
			active.Add(-1)
			completed.Add(1)
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	pool.Shutdown()

	if got := completed.Load(); got != totalJobs {
		t.Fatalf("expected %d completed jobs, got %d", totalJobs, got)
	}
	if got := maxActive.Load(); got > workers {
		t.Fatalf("concurrency limit exceeded: maxActive=%d, limit=%d", got, workers)
	}
}

func TestPool_BackpressureAndContextCancel(t *testing.T) {
	pool := NewPool(1, 1)
	ctx := context.Background()
	pool.Start(ctx)

	block := make(chan struct{})
	started := make(chan struct{})

	// 1. iş tek worker'ı bloklar.
	if err := pool.Submit(ctx, func(_ context.Context) {
		close(started)
		<-block
	}); err != nil {
		t.Fatalf("first submit failed: %v", err)
	}
	<-started

	// 2. iş kapasitesi 1 olan buffer'ı doldurur.
	if err := pool.Submit(ctx, func(_ context.Context) {}); err != nil {
		t.Fatalf("second submit failed: %v", err)
	}

	// 3. iş: worker meşgul ve buffer dolu -> backpressure bloklamalı ve kısa timeout ile çıkmalı.
	shortCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()

	err := pool.Submit(shortCtx, func(_ context.Context) {})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded due to backpressure, got %v", err)
	}

	close(block)
	pool.Shutdown()
}

func TestPool_RecoversFromPanic(t *testing.T) {
	pool := NewPool(1, 4)
	ctx := context.Background()
	pool.Start(ctx)

	var afterPanic atomic.Bool

	if err := pool.Submit(ctx, func(_ context.Context) {
		panic("simulated worker panic")
	}); err != nil {
		t.Fatalf("panic job submit failed: %v", err)
	}

	if err := pool.Submit(ctx, func(_ context.Context) {
		afterPanic.Store(true)
	}); err != nil {
		t.Fatalf("followup job submit failed: %v", err)
	}

	pool.Shutdown()

	if !afterPanic.Load() {
		t.Fatalf("expected worker to stay alive and process job after panic")
	}
}
