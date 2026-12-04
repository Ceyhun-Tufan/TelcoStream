package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"telco-stream/internal/domain"
	"telco-stream/internal/kafka"
	"telco-stream/internal/quota"
	"telco-stream/internal/storage"
	"telco-stream/internal/worker"
	"telco-stream/pkg/telemetry"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	kafkago "github.com/segmentio/kafka-go"
)

const (
	cdrTopic        = "cdr-events"
	alertTopic      = "quota-alerts"
	consumerGroupID = "quota-engine-group"
	redisAddr       = "localhost:6379"
	postgresDSN     = "postgres://postgres:postgres@localhost:5432/telco_stream?sslmode=disable"
	metricsAddr     = ":9090"
	numWorkers      = 8
	queueSize       = 1000
	jobTimeout      = 5 * time.Second
	shutdownTimeout = 10 * time.Second
)

func main() {
	log.Println("Starting Quota Engine Service...")

	kafkaBrokers := []string{"localhost:9092"}

	// 0. Prometheus metrics HTTP sunucusu (:9090/metrics)
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", telemetry.Handler())
	metricsServer := &http.Server{
		Addr:        metricsAddr,
		Handler:     metricsMux,
		ReadTimeout: 5 * time.Second,
	}
	go func() {
		log.Printf("Quota Engine metrics listening on %s/metrics", metricsAddr)
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("metrics server error: %v", err)
		}
	}()

	// 1. Redis bağlantısı
	rdb := redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})
	defer func() {
		if err := rdb.Close(); err != nil {
			log.Printf("failed to close redis client: %v", err)
		}
	}()

	// 2. PostgreSQL connection pool ve Micro-Batch Writer
	dbCtx, cancelDB := context.WithTimeout(context.Background(), 5*time.Second)
	pgPool, err := pgxpool.New(dbCtx, postgresDSN)
	cancelDB()
	if err != nil {
		log.Fatalf("failed to connect to postgres: %v", err)
	}
	defer pgPool.Close()

	persister := storage.NewPostgresPersister(pgPool)
	batchWriter := storage.NewBatchWriter(persister, storage.BatchWriterConfig{
		BatchSize:     storage.DefaultBatchSize,
		FlushInterval: storage.DefaultFlushInterval,
		OnFlush: func(batchSize int, duration time.Duration, err error) {
			telemetry.DBBatchFlushDuration.Observe(duration.Seconds())
			if err == nil {
				telemetry.DBBatchSize.Observe(float64(batchSize))
			}
		},
	})

	// 3. Kafka Consumer (cdr-events) ve Alert Producer (quota-alerts)
	consumer := kafka.NewConsumer(kafkaBrokers, cdrTopic, consumerGroupID)
	defer func() {
		if err := consumer.Close(); err != nil {
			log.Printf("failed to close kafka consumer: %v", err)
		}
	}()

	alertProducer := kafka.NewAlertProducer(kafkaBrokers, alertTopic)
	defer func() {
		if err := alertProducer.Close(); err != nil {
			log.Printf("failed to close kafka alert producer: %v", err)
		}
	}()

	// 4. Quota Engine ve Worker Pool
	store := quota.NewRedisQuotaStore(rdb)
	engine := quota.NewEngine(store, alertProducer)

	pool := worker.NewPool(numWorkers, queueSize)

	consumerCtx, cancelConsumer := context.WithCancel(context.Background())
	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	defer cancelWorkers()

	pool.Start(workerCtx)
	log.Printf("Worker pool started (workers=%d, queue=%d)", numWorkers, queueSize)

	// 5. Kafka Consumer okuma döngüsü
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		for {
			msg, err := consumer.FetchMessage(consumerCtx)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					log.Println("Kafka consumer loop stopped due to shutdown.")
					return
				}
				log.Printf("failed to fetch message from kafka: %v", err)
				continue
			}

			m := msg
			err = pool.Submit(consumerCtx, func(ctx context.Context) {
				telemetry.WorkerQueueDepth.Set(float64(pool.QueueLen()))
				handleMessage(ctx, consumer, engine, batchWriter, m)
			})
			telemetry.WorkerQueueDepth.Set(float64(pool.QueueLen()))
			if err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}
				log.Printf("failed to submit job to worker pool: %v", err)
			}
		}
	}()

	// 6. Graceful Shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	<-quit
	log.Println("Shutdown signal received, stopping Quota Engine gracefully...")

	// Adım A: Yeni Kafka mesajı çekmeyi durdur.
	cancelConsumer()
	<-consumerDone

	// Adım B: Aktif worker işlerinin bitmesini bekle.
	poolDone := make(chan struct{})
	go func() {
		defer close(poolDone)
		pool.Shutdown()
	}()

	select {
	case <-poolDone:
		log.Println("All in-flight worker jobs completed cleanly.")
	case <-time.After(shutdownTimeout):
		log.Printf("Shutdown timeout (%s) exceeded, cancelling remaining workers...", shutdownTimeout)
		cancelWorkers()
		<-poolDone
	}

	// Adım C: Buffer'da kalan CDR kayıtlarını PostgreSQL'e son kez flush et.
	log.Println("Flushing remaining CDR batch to PostgreSQL...")
	batchWriter.Close()

	// Adım D: Metrics HTTP sunucusunu kapat.
	metricsCtx, cancelMetrics := context.WithTimeout(context.Background(), 3*time.Second)
	_ = metricsServer.Shutdown(metricsCtx)
	cancelMetrics()

	log.Println("Quota Engine service stopped safely.")
}

func handleMessage(
	ctx context.Context,
	consumer kafka.Consumer,
	engine *quota.Engine,
	batchWriter *storage.BatchWriter,
	msg kafkago.Message,
) {
	jobCtx, cancel := context.WithTimeout(ctx, jobTimeout)
	defer cancel()

	var event domain.CDREvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		telemetry.CDRProcessedTotal.WithLabelValues("invalid").Inc()
		log.Printf("poison pill (invalid json) at partition=%d offset=%d: %v", msg.Partition, msg.Offset, err)
		commitOrLog(jobCtx, consumer, msg)
		return
	}

	if err := event.Validate(); err != nil {
		telemetry.CDRProcessedTotal.WithLabelValues("invalid").Inc()
		log.Printf("poison pill (validation failed) event_id=%s partition=%d offset=%d: %v", event.EventID, msg.Partition, msg.Offset, err)
		commitOrLog(jobCtx, consumer, msg)
		return
	}

	if err := engine.ProcessCDR(jobCtx, event); err != nil {
		telemetry.CDRProcessedTotal.WithLabelValues("error").Inc()
		log.Printf("failed to process cdr event_id=%s subscriber=%s: %v", event.EventID, event.SubscriberID, err)
		return
	}

	if err := batchWriter.Add(jobCtx, event); err != nil {
		telemetry.CDRProcessedTotal.WithLabelValues("error").Inc()
		log.Printf("failed to enqueue cdr for batch persistence event_id=%s: %v", event.EventID, err)
		return
	}

	telemetry.CDRProcessedTotal.WithLabelValues("success").Inc()
	commitOrLog(jobCtx, consumer, msg)
}

func commitOrLog(ctx context.Context, consumer kafka.Consumer, msg kafkago.Message) {
	if err := consumer.CommitMessages(ctx, msg); err != nil {
		log.Printf("failed to commit offset partition=%d offset=%d: %v", msg.Partition, msg.Offset, err)
	}
}
