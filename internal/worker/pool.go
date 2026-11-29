package worker

import (
	"context"
	"log"
	"sync"
)

// Job, worker pool içinde çalıştırılacak tek bir iş birimidir.
type Job func(ctx context.Context)

// Pool, sabit sayıda goroutine ve sınırlı kuyrukla (backpressure) çalışan iş havuzudur.
type Pool struct {
	numWorkers int
	jobs       chan Job
	wg         sync.WaitGroup
	startOnce  sync.Once
	closeOnce  sync.Once
}

// NewPool, belirtilen işçi sayısı ve kuyruk kapasitesiyle yeni bir havuz oluşturur.
func NewPool(numWorkers, queueSize int) *Pool {
	if numWorkers <= 0 {
		numWorkers = 1
	}
	if queueSize <= 0 {
		queueSize = 1
	}

	return &Pool{
		numWorkers: numWorkers,
		jobs:       make(chan Job, queueSize),
	}
}

// Start, sabit sayıdaki worker goroutine'lerini başlatır.
func (p *Pool) Start(ctx context.Context) {
	p.startOnce.Do(func() {
		for i := 0; i < p.numWorkers; i++ {
			p.wg.Add(1)
			go p.runWorker(ctx, i+1)
		}
	})
}

func (p *Pool) runWorker(ctx context.Context, id int) {
	defer p.wg.Done()
	for job := range p.jobs {
		p.safeRun(ctx, id, job)
	}
}

// safeRun, tek bir işin panic atarak tüm servisi veya worker'ı öldürmesini engeller.
func (p *Pool) safeRun(ctx context.Context, workerID int, job Job) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[worker-%d] panic recovered: %v", workerID, r)
		}
	}()
	job(ctx)
}

// Submit, kuyruğa yeni bir iş ekler. Kuyruk doluysa yer açılana kadar bloklanır (backpressure).
// Context iptal edilirse bloklanmadan ctx.Err() döner.
// Not: Shutdown() çağrıldıktan sonra Submit() çağrılmamalıdır.
func (p *Pool) Submit(ctx context.Context, job Job) error {
	// Eğer context zaten iptal edildiyse kuyruğa yeni iş sokma.
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	select {
	case p.jobs <- job:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// QueueLen, kuyrukta bekleyen iş sayısını döner (metrik/gözlemlenebilirlik için).
func (p *Pool) QueueLen() int {
	return len(p.jobs)
}

// Shutdown, yeni iş alımını kapatır ve kuyruktaki + çalışan tüm işlerin bitmesini bekler.
func (p *Pool) Shutdown() {
	p.closeOnce.Do(func() {
		close(p.jobs)
	})
	p.wg.Wait()
}
